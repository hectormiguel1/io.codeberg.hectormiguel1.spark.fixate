# Fixate component Architecture & Technical Reference

This document provides a low-level, developer-grade component architecture and technical reference for **Fixate**. It covers the internal mechanics, structural layouts, memory management strategies, and algorithm specifications for both the native Odin engine (`fixate-core`) and the Scala Spark DataSource (`fixate-spark`) layer.

---

## 1. End-to-End System Topology

Fixate is designed to bypass the JVM garbage collector and achieve near-bare-metal parsing performance. The system achieves this by establishing a direct off-heap pipeline between an asynchronous disk-reader thread (Scala) and an off-heap parser thread (Odin), feeding directly into Apache Spark's Catalyst engine without JNI call transitions in the hot path.

```mermaid
graph TD
    subgraph Storage [Storage & I/O]
        File["Mainframe Data (.gz / CSV / Fixed-Width)"]
        Hadoop["Hadoop FileSystem Stream"]
    end

    subgraph JVM ["JVM Spark Task (Thread 1 Context)"]
        PartReader["FixatePartitionReader"]
        Loader["NativeLibLoader"]
        Panama["Project Panama (FFM API)"]
        ReaderThread["Thread 1: Scala Reader Daemon"]
    end

    subgraph SharedMemory ["Shared Off-Heap Memory Arena (Single Allocation)"]
        subgraph RB1 ["Ring Buffer 1 (Compressed Bytes)"]
            RB1_Header["Control Block: capacity, write_ptr, read_ptr, eof"]
            RB1_Data["Circular Data Buffer (64KB - 1MB)"]
        end
        subgraph RB2 ["Ring Buffer 2 (Parsed Rows)"]
            RB2_Header["Control Block: capacity, write_ptr, read_ptr, done, err"]
            RB2_Slots["OutputRowSlot Array (uintptr address, i32 size)"]
        end
        RowPool["UnsafeRow Pre-allocated Buffer Pool"]
        ArenaAlloc["mem.Arena Metadata"]
    end

    subgraph Native ["Odin Native Layer (Thread 2 Context)"]
        EngineInstance["EngineInstance (main.odin)"]
        Thread2["Thread 2: Odin Parser Loop"]
        Zlib["zlib-ng Wrapper (zlib_decompress.odin)"]
        SIMD["SIMD Scanner (char_search.odin)"]
        RowWriter["UnsafeRowWriter (unsafe_row.odin)"]
        ParserHelpers["Zero-Trim & Decimal Parsers"]
    end

    subgraph Spark ["Spark Execution Engine"]
        WSCG["Whole-Stage Code Generation (WSCG) Iterator"]
    end

    %% Data Flow
    File -->|"Read Chunks"| Hadoop
    Hadoop -->|"InputStream.read()"| ReaderThread
    ReaderThread -->|"Zero-Copy Segment Write"| RB1_Data
    ReaderThread -->|"Volatile Increment write_ptr"| RB1_Header
    ReaderThread -->|"fixate_notify_pushed()"| Thread2
    
    Thread2 -->|"Read & Advance read_ptr"| RB1_Header
    RB1_Data -->|"Stream Decompress"| Zlib
    Zlib -->|"Search Delimiters (AVX2/SSE2)"| SIMD
    SIMD -->|"Parse fields & serialize"| RowWriter
    RowWriter -->|"Write into Pool Slot"| RowPool
    Thread2 -->|"Enqueue Pointer & Size"| RB2_Slots
    Thread2 -->|"Volatile Increment write_ptr"| RB2_Header

    WSCG -->|"next() / get()"| PartReader
    PartReader -->|"Read write_ptr & read_ptr (No Downcall)"| RB2_Header
    RB2_Slots -->|"Zero-Copy Byte Segment Copy"| Panama
    Panama -->|"Wrap as UnsafeRow"| WSCG
    PartReader -->|"Volatile Increment read_ptr"| RB2_Header
    
    style JVM fill:#243a21,stroke:#4e9a43,stroke-width:2px
    style SharedMemory fill:#1c2b3c,stroke:#4a76a8,stroke-width:2px
    style Native fill:#3c2415,stroke:#b85c14,stroke-width:2px
    style Spark fill:#2d1b33,stroke:#7b2c9e,stroke-width:2px
```

---

## 2. Memory Arena Lifecycle & Layout

To guarantee deterministic memory overhead and prevent memory fragmentation, the entire lifetime of a Fixate partition reader is backed by a **single off-heap memory arena**. 

### 2.1 The Required Memory Calculation (`fixate_get_required_memory_size`)
During initialization, the Scala layer queries `fixate_get_required_memory_size` to calculate the exact allocation footprint. This ensures that the Odin native layer never needs to make system allocation downcalls (`malloc` / `free`) during execution. The size is calculated as the sum of:
1. `size_of(EngineInstance)` + alignment padding.
2. Compiled schema blueprint size + header blueprint size + trailer blueprint size.
3. Length of the null guard sentinel string (if any).
4. Ring Buffer 1 header size + circular compressed data buffer capacity.
5. Ring Buffer 2 header size + output slot array size ($slots \times 16$ bytes).
6. UnsafeRow buffer pool: $slots \times (\text{calculated\_max\_row\_size} + 65536)$ bytes (where 64KB is added for safe variable-length field headroom).
7. Pending raw record pool (if `skip_trailer_lines > 0`): $trailers \times 64KB$.
8. A 1MB local decompression buffer.
9. System thread handle size for the parser.
10. A 128KB general alignment padding safety buffer.
11. Filters array + copied string value copies.

### 2.2 Arena Physical Layout Diagram

```
+---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------+
| EngineInstance | Blueprints (copied) | RB1 Control Block | RB1 Data Circular Buffer | RB2 Control Block | RB2 Output Slot Array | Row Buffer 1 | Row Buffer 2 | ... | Row Buffer N | Sliding Trailer Buffer | Local Decomp Buffer (1MB) | Thread States | Alignment Padding |
+---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------+
^                                                                                                                                                                                                                                                                                 ^
|-- Shared Memory Arena (Mapped via Java Project Panama MemorySegment) ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
```

### 2.3 Destructor Phase
When the partition finishes or errors out:
1. Scala calls `fixate_destroy` passing the engine handle.
2. Odin flags `destroy_requested = true` and posts to the semaphore to wake Thread 2.
3. Thread 2 terminates its loop, cleans up local handles (e.g. zlib-ng stream), and exits.
4. Scala joins Thread 2 and closes the Java `Arena` wrapper. Closing the Project Panama arena invalidates all mapped memory offsets and returns the entire block back to the host operating system immediately.

---

## 3. Odin Native Parser Core (`fixate-core`)

The native layer operates at bare-metal speed using LLVM compiler optimizations, custom SIMD vector sweeps, and target-specific registers.

### 3.1 `blueprint.odin` (Schema Representation)
Stores column coordinates and nested structs.

#### Struct Definition
```odin
FieldDefinition :: struct {
    type_code:      u8,                 // 0=String, 1=Int, 2=Long, 3=Struct, 4=Array, 5=Decimal
    precision:      u8,                 // Decimal precision (only for type_code = 5)
    scale:          u8,                 // Decimal scale (only for type_code = 5)
    _padding:       u8,                 // 1-byte compiler padding
    offset:         u32,                // Byte offset of this field in the parent record
    length:         u32,                // Byte length of this field in the parent record
    nested_fields:  [^]FieldDefinition, // Pointer to child fields for Struct types
    field_count:    u32,                // Number of child fields for Struct types
    array_element:  ^FieldDefinition,   // Element definition for Array types
    array_count:    u32,                // Fixed size of the array for Array types
}
```
* **ABI Layout Padding Packing**: To maintain compatibility with Panama layout segment assertions without expanding the struct footprint (which must match the 48-byte layout on the JVM), `precision` and `scale` are packed into the structural padding bytes located directly between the 1-byte `type_code` and 4-byte `offset`.
* **Utility Procedures**:
  - `deep_copy_field_def`: Recursively replicates the FieldDefinition tree inside the engine's memory arena.
  - `calculate_max_row_size`: Recursively computes the maximum possible byte length of a serialized `UnsafeRow` to size the buffer pool safely.

---

### 3.2 `char_search.odin` (SIMD Scanner)
Scans uncompressed streams for record delimiter characters (e.g. `\n`).

```mermaid
graph TD
    Start[char_search_dispatch] --> Detect{Check CPU Features}
    Detect -->|.avx2 supported| AVX2[char_search_avx2]
    Detect -->|.avx2 not supported| SSE2[char_search_sse2]

    subgraph AVX2Loop ["AVX2 Vector Search (32-byte chunks)"]
        AVX2_Init[Load 32 copies of delimiter into ymm register] --> AVX2_Cond{Remaining bytes >= 32?}
        AVX2_Cond -->|Yes| AVX2_Load[Load 32 bytes from stream into ymm register]
        AVX2_Load --> AVX2_Cmp[Compare lanes for equality]
        AVX2_Cmp --> AVX2_Mask[Extract MSBs to form a 32-bit mask]
        AVX2_Mask --> AVX2_Check{Mask != 0?}
        AVX2_Check -->|Yes| AVX2_Found[Index = Trailing Zeros count. Return offset]
        AVX2_Check -->|No| AVX2_Next[Advance index by 32] --> AVX2_Cond
        AVX2_Cond -->|No| Scalar[Fallback to Byte-by-Byte Scalar Scan]
    end

    subgraph SSE2Loop ["SSE2 Vector Search (16-byte chunks)"]
        SSE2_Init[Load 16 copies of delimiter into xmm register] --> SSE2_Cond{Remaining bytes >= 16?}
        SSE2_Cond -->|Yes| SSE2_Load[Load 16 bytes from stream into xmm register]
        SSE2_Load --> SSE2_Cmp[Compare lanes for equality]
        SSE2_Cmp --> SSE2_Mask[Extract MSBs to form a 16-bit mask]
        SSE2_Mask --> SSE2_Check{Mask != 0?}
        SSE2_Check -->|Yes| SSE2_Found[Index = Trailing Zeros count. Return offset]
        SSE2_Check -->|No| SSE2_Next[Advance index by 16] --> SSE2_Cond
        SSE2_Cond -->|No| Scalar
    end

    Scalar --> Final[Return index or -1 if not found]
```

* **Compilation Attributes**: `char_search_avx2` is compiled with `@(enable_target_feature = "avx2")`. This isolates AVX2 instructions from the rest of the library, keeping the generic compilation compatible with baseline CPUs while targeting modern SIMD vector registers in the scanning loop.
* **Vector Mechanics**:
  - `simd.extract_msbs` aggregates the sign-bits of vector comparison results into a scalar integer mask (`u32` for AVX2, `u16` for SSE2).
  - `intrinsics.count_trailing_zeros(mask)` uses hardware-level bit instruction instructions (`TZCNT`/`BSF`) to return the index of the first matching delimiter instantly.

---

### 3.3 `decimal_parser.odin` (Decimal & BigInteger Processor)
Decodes decimal digits and converts high-precision numbers to Spark's internal BigInteger representation.

#### 1. Decimal Parsing (`parse_decimal_fast`)
A zero-allocation parsing procedure that ignores leading sign/space padding and compiles numbers into `i128` values:
1. Skips leading whitespace characters (`' '`, `'\t'`, `'\r'`, `'\n'`).
2. Checks sign characters (`'-'` or `'+'`).
3. Sweeps characters; when a dot (`'.'`) is hit, it tracks subsequent decimal points.
4. Digits past the decimal point are processed up to the configured `scale`. Digits exceeding scale are truncated.
5. If the decimal digit count is less than the target scale, it multiplies the accumulator by 10 for each missing decimal.
6. Returns the final scaled `i128` value.

#### 2. Two's Complement BigInteger Serialization (`i128_to_biginteger_bytes`)
Spark SQL represents decimals with precision $> 18$ using Java `BigInteger` byte formatting. To format a native `i128` value into a compatible big-endian two's-complement byte slice:
1. Extracts the bytes from the `i128` value in a loop: `byte_buf[15 - i] = u8(val & 0xFF); val >>= 8`.
2. Computes the target sign byte (`0xFF` if negative, `0x00` if positive).
3. Finds the first non-redundant byte index by skipping leading bytes that match the sign.
4. Checks if the Most Significant Bit (MSB) of the resulting slice matches the sign of the value.
5. **MSB Sign Check**: If the MSB is set but the value is positive, or if the MSB is clear but the value is negative, it decrements the starting index by 1 to include a sign-extension byte (preventing positive numbers from being interpreted as negative, and vice-versa).
6. Copies the formatted bytes to the target buffer and returns the serialized length.

---

### 3.4 `unsafe_row.odin` (Spark UnsafeRow Serializer)
Writes binary Catalyst-compliant structures directly into shared off-heap slots.

#### UnsafeRow Layout Specification
```
+-----------------------------------+-----------------------------------+-----------------------------------+
|  Null Bitset Section (8-byte aligned) | Fixed-Width 8-Byte Fields Section | Variable-Width Data Section       |
+-----------------------------------+-----------------------------------+-----------------------------------+
```
1. **Null Bitset Section**:
   - Composed of $N$ 64-bit words where $N = \lceil field\_count / 64 \rceil$.
   - A set bit at index $i$ indicates that column $i$ is NULL.
2. **Fixed-Width Fields Section**:
   - Each column has an 8-byte slot.
   - Int32 / Long values are stored inline inside the slot (Int32 is sign-extended to 64-bit).
   - Variable-width types (Strings, Structs, Arrays, Large Decimals) store an 8-byte pointer containing:
     * **Upper 32-bits**: Offset of the field relative to the start of the UnsafeRow.
     * **Lower 32-bits**: Length of the serialized field in bytes.
3. **Variable-Width Data Section**:
   - Contains raw string bytes, nested structs, arrays, or large decimal BigInteger bytes.
   - All variable-width blocks must be padded to 8-byte boundaries.

#### Latin-1 to UTF-8 Translation
If `EngineConfig.encoding` is set to `2` (ISO-8859-1 / Latin-1):
- `latin1_to_utf8_size` scans the input byte slice and counts character bytes: characters $\ge 128$ require 2 bytes in UTF-8.
- `latin1_to_utf8_copy` writes translated bytes into the UnsafeRow buffer using two-byte prefix formatting (`0xC0` and `0x80`).

---

### 3.5 `writer_helpers.odin` (Zero-Trim Parsing & Schema Traversal)
Provides fast, zero-copy parsing procedures and orchestrates recursive parsing.

* **Zero-Trim Happy Path**:
  Conventional parsers sweep numeric slices to strip whitespace before converting digits. Fixate's `parse_int_fast` and `parse_long_fast` skip spaces and convert characters in a **single pass**:
  ```odin
  // Happy Path: accumulate digits directly from untrimmed slice
  for idx < len(s) {
      c := s[idx]
      if c >= '0' && c <= '9' {
          accum = accum * 10 + (c - '0')
      } ...
  }
  ```
  If parsing succeeds, it avoids the whitespace trim phase entirely. If an invalid character is encountered, it falls back to `trim_space_bytes` to check if the field matches a null guard or is blank.
* **Recursive Struct & Array Serialization**:
  - `write_nested_struct`: Instantiates a sub-`UnsafeRowWriter` targeting the variable-length memory segment of the parent row. It recursively parses child fields and updates the parent row's fixed-width slot pointer.
  - `write_nested_array`: Builds arrays according to Spark's `UnsafeArrayData` layout:
    ```
    +------------------------------+---------------------------+---------------------------------+
    | Number of Elements (8 bytes) | Null Bitset (8-byte words) | Fixed-Width Element Values      |
    +------------------------------+---------------------------+---------------------------------+
    ```

---

### 3.6 `ring_buffer.odin` (Lock-Free Shared Queues)
Defines off-heap ring buffer control blocks.

```odin
RingBuffer1Header :: struct {
    capacity:    i64, // Size of the data buffer in bytes
    write_ptr:   i64, // Monotonic byte write pointer (updated by Scala)
    read_ptr:    i64, // Monotonic byte read pointer (updated by Odin)
    eof:         i32, // EOF flag set by Scala (1 = EOF, 0 = active)
    _padding:    i32, // Alignment padding
    full_stalls: i64, // Number of times Scala writer thread parked (telemetry)
}

RingBuffer2Header :: struct {
    capacity:     i64,  // Maximum number of slots in the ring buffer
    write_ptr:    i64,  // Monotonic slot write pointer / parser index (updated by Odin)
    read_ptr:     i64,  // Monotonic slot read pointer / Spark read index (updated by Scala)
    done:         bool, // Done flag set by Odin when finished parsing all rows
    err:          bool, // Error flag set by Odin on FAILFAST parsing error
    _padding:     [6]u8,// Alignment padding
    full_stalls:  i64,  // Number of times Odin parser thread slept because RB2 was full (telemetry)
    empty_stalls: i64,  // Number of times Spark task thread parked because RB2 was empty (telemetry)
}

OutputRowSlot :: struct {
    address: u64,    // Physical pointer address of the UnsafeRow
    size:    i32,    // Length of the UnsafeRow bytes
    padding: i32,    // Structure alignment padding
}
```

* **Modular Arithmetic Pointer Updates**:
  Since pointers monotonically increment, index locations are resolved using modulo math: `index = ptr % capacity`. Space and unread byte metrics are calculated thread-safely without locks using `write_ptr - read_ptr`.

---

### 3.7 `zlib_decompress.odin` (zlib-ng Wrapper)
Integrates native zlib decompression into the pipeline.

* **Configuration**: `inflateInit2` is called with `windowBits = 47`. The value 47 acts as a bitmask (`15 + 32`) that enables automatic header detection, allowing the engine to parse both standard GZIP and raw zlib streams seamlessly.
* **Reuse**: `decompressor_reset` calls `inflateReset` to reset decompression states between members without releasing and re-allocating internal zlib tables.

---

### 3.8 `parser_thread.odin` (Thread 2 Loop Coordinator)
Manages the native parser thread execution loop.

```mermaid
sequenceDiagram
    participant Thread1 as "Thread 1: Scala Reader"
    participant S1 as "Ring Buffer 1"
    participant Thread2 as "Thread 2: Odin Parser"
    participant S2 as "Ring Buffer 2"

    loop Parser Execution Loop
        Thread2->>S1: Read write_ptr & read_ptr
        alt RB1 is empty
            Thread2->>Thread2: Block on semaphore (rb1_sem)
            Thread1->>S1: Push compressed bytes
            Thread1->>Thread2: Wake up semaphore (sema_post)
        end
        Thread2->>Thread2: Compact local decompression buffer (Shift unparsed bytes)
        Thread2->>Zlib: Decompress compressed chunk to local buffer
        Thread2->>Thread2: Scan for line delimiters (SIMD Dispatch)
        loop Parse Record Loop
            Thread2->>Thread2: Verify schema constraints & evaluate filters
            alt Malformed record
                alt FAILFAST
                    Thread2->>S2: Set err = true, abort thread
                else PERMISSIVE
                    Thread2->>Thread2: Serialize as corrupt record
                else DROPMALFORMED
                    Thread2->>Thread2: Skip record
                end
            end
            alt RB2 is full (Backpressure)
                Thread2->>Thread2: Sleep (100 microseconds)
            end
            Thread2->>Thread2: Serialize record into pre-allocated UnsafeRow pool
            Thread2->>S2: Enqueue slot & increment write_ptr
        end
    end
```

---

## 4. Scala Spark DataSource Layer (`fixate-spark`)

Provides integration with Spark DataSource V2 APIs and handles low-overhead off-heap data mapping.

### 4.1 `DataSource.scala` (Plan Resolver)
Hooks into Spark Catalyst planning.
* Implements `TableProvider` to resolve option configurations.
* Returns a custom `Table` mapping schema inputs.
* Integrates `SupportsPushDownRequiredColumns` (column pruning) and `SupportsPushDownFilters` (filter pushdown) to prune schemas before code generation.
* Declares `supportedCustomMetrics()` on `FixateScan` returning `CustomSumMetric` bindings for:
  - `rb1_full_stalls`: Counts write stalls in Ring Buffer 1.
  - `rb2_full_stalls`: Counts read/parse stalls in Ring Buffer 2.
  - `rb2_empty_stalls`: Counts empty buffer stalls from the Spark task thread.

---

### 4.2 `Layouts.scala` (Project Panama Layouts)
Provides direct layout bindings matching the native structures:
* `FieldDefinitionLayout`: A 48-byte layout mapping the `FieldDefinition` struct, complete with padding fields to align nested pointers.
* `EngineConfigLayout`: A 64-byte layout mapping configuration settings.
* `OutputRowSlotLayout`: A 16-byte layout mapping ready rows.
* `RingBuffer1HeaderLayout`: A 40-byte layout mapping the Ring Buffer 1 control block.
* `RingBuffer2HeaderLayout`: A 48-byte layout mapping the Ring Buffer 2 control block.
* `FilterDefinitionLayout`: A 40-byte layout mapping pushed down filter rules.

---

### 4.3 `NativeLibLoader.scala` (OS & Architecture Linker)
Loads the shared library and maps C symbols to executable Java MethodHandles.
* **Platform Resolution**: Inspects `os.name` and `os.arch` system properties to resolve targets:
  - Linux x86_64: `natives/linux_x64/libfixate_core.so`
  - Linux ARM64: `natives/linux_arm64/libfixate_core.so`
  - Windows x64: `natives/windows_x64/fixate_core.dll`
* **Resource Extraction**: If packaged in a JAR, extracts the shared library from resources to a temporary file (`Files.createTempFile`) and loads it using `System.load`.
* **Project Panama Downcalls**: Binds native procedures to MethodHandles using `Linker.nativeLinker().downcallHandle(...)`.

---

### 4.4 `FixatePartitionReader.scala` (Thread 1 & Hot-Path Consumer)
Manages schema compilation, background I/O reading, and hot path consumption.

#### 1. Schema Compiler
Recursively traverses Spark `DataType` nodes to compile them into off-heap `FieldDefinition` segments:
- `IntegerType`: Mapped as type code `1`.
- `LongType`: Mapped as type code `2`.
- `StringType`: Mapped as type code `0`.
- `DecimalType`: Mapped as type code `5` with `precision` and `scale`.
- `StructType`: Mapped as type code `3`. Child fields are compiled into contiguous memory blocks referenced by `nested_fields` pointers.
- `ArrayType`: Mapped as type code `4`. Element definitions are compiled and referenced by the `array_element` pointer.

#### 2. Thread 1 Background Reader (Producer)
Spawns a background daemon thread that reads raw bytes from Hadoop FileSystem streams and copy them to Ring Buffer 1:
```scala
private def pushChunksToRingBuffer(tempBuffer: Array[Byte], bytesRead: Int): Unit = {
  ...
  while (bytesWritten < bytesRead && !destroyRequested) {
    val writePtr = rb1Addr.get(ValueLayout.JAVA_LONG, 8)
    val readPtr = rb1Addr.get(ValueLayout.JAVA_LONG, 16)
    val space = rb1Capacity - (writePtr - readPtr)
    
    if (space == 0) {
      LockSupport.parkNanos(100000) // 100 microseconds (Backpressure)
    } else {
      val toWrite = Math.min(space, bytesRead - bytesWritten).toInt
      val writeIdx = (writePtr % rb1Capacity).toInt
      val firstPart = Math.min(toWrite, rb1Capacity.toInt - writeIdx)

      MemorySegment.copy(MemorySegment.ofArray(tempBuffer), bytesWritten, rb1DataSegment, writeIdx, firstPart)
      if (toWrite > firstPart) {
        MemorySegment.copy(MemorySegment.ofArray(tempBuffer), bytesWritten + firstPart, rb1DataSegment, 0, toWrite - firstPart)
      }
      rb1Addr.set(ValueLayout.JAVA_LONG, 8, writePtr + toWrite) // Increment write pointer
      VarHandle.fullFence()
      bytesWritten += toWrite
      NativeLibLoader.fixate_notify_pushed.invoke(engineHandle) // Wake Odin parser thread
    }
  }
}
```

#### 3. Hot-Path Row Consumer (`next()`)
Invoked by Spark's Whole-Stage Code Generation iterator thread. It runs with **zero downcall overhead**:
1. Reads `write_ptr` and `read_ptr` from Ring Buffer 2's off-heap control block using Project Panama memory accessors.
2. If `read_ptr < write_ptr`:
   - Resolves the slot index: `slotIdx = (readPtr % rb2Capacity)`.
   - Reads the physical address and size of the serialized `UnsafeRow` from the slot.
   - Copies the bytes directly to a JVM-managed heap array:
     ```scala
     val bytes = new Array[Byte](rowSize)
     val srcSeg = MemorySegment.ofAddress(rowAddr).reinterpret(rowSize)
     MemorySegment.copy(srcSeg, ValueLayout.JAVA_BYTE, 0L, bytes, 0, rowSize)
     ```
   - Wraps the heap array in an `UnsafeRow` container class.
   - Updates `read_ptr` to release the slot in the pool.
   - Returns `true`.
3. If `read_ptr == write_ptr` (Empty):
   - Checks the error flag. If set, throws a `SparkException` immediately.
   - Checks the done flag. If set, returns `false` (EOF reached).
   - If parsing is still active, it calls `LockSupport.parkNanos(1000)` (1 microsecond) to yield the CPU and check again on the next tick.

#### 4. Custom Task Metrics Reporter (`currentMetricsValues()`)
Exposes partition-level telemetry counters back to the driver for Spark UI visualization:
- Populates an array of `CustomTaskMetric` objects wrapping distinct counts and elapsed times (in milliseconds) for `rb1_full_stalls`, `rb2_full_stalls`, and `rb2_empty_stalls` read dynamically off-heap.

---

### 4.5 Diagnostic Telemetry & Backpressure Analysis
To evaluate backpressure stall durations and optimize buffer dimensions, both the native and JVM layers maintain thread-safety-aware telemetry metrics:
1. **Scala Reader (Thread 1) Stalls**: Tracks the number of write stalls and the total elapsed nanoseconds spent blocked when Ring Buffer 1 is full.
2. **Odin Parser (Thread 2) Stalls**: Tracks the number of read/parse stalls and the total elapsed nanoseconds spent blocked when Ring Buffer 2 is full.
3. **Spark Executor (Consumer) Stalls**: Tracks the number of empty queue stalls and the total elapsed nanoseconds spent blocked when Ring Buffer 2 is empty.

Upon reader completion/close phase, statistics are output to Spark stderr/stdout in the following format:
```text
[Fixate Telemetry] Path: /tmp/fixate-test-13766581417775244034/ascii.gz
  -> Total compressed bytes read               : 30
  -> Total records parsed and emitted           : 1
  -> Thread 1 (Scala Reader) RB1 Full Stalls   : 0 stalls, total stalled time = 0.000 ms, avg stall time = 0.000 ms
  -> Thread 2 (Odin Parser) RB2 Full Stalls    : 0 stalls, total stalled time = 0.000 ms, avg stall time = 0.000 ms
  -> Spark Executor Thread RB2 Empty Stalls    : 1 stalls, total stalled time = 0.459 ms, avg stall time = 0.459 ms
```
This telemetry helps engineers tune config options (`rb1_size`, `rb2_slots`) to achieve perfect balance and pipeline utilization.

---

## 5. Pipeline Tuning & Coding Around Stalls

Because the Fixate reader relies on a 3-stage concurrent pipeline (Scala I/O Reader $\rightarrow$ Odin Parser $\rightarrow$ Spark Task Thread), performance depends on balancing the throughput of each stage. If any stage is mismatched, backpressure accumulates and causes threads to block (stalling).

### 5.1 Identifying the Bottleneck

By inspecting the benchmark runner output or the driver-aggregated custom metrics, you can identify the bottleneck operator:

| Diagnostic Pattern | Bottleneck Stage | Primary Cause | Mitigation |
| :--- | :--- | :--- | :--- |
| High `rb1_full_stalls` | **Odin Parser (Stage 2)** | Native parser cannot keep up with disk/network read throughput. | Increase decompression buffer size; optimize field/schema compilation; check if complex structures (arrays/structs) dominate. |
| High `rb2_full_stalls` | **Spark Engine (Stage 3)** | Spark is delayed by downstream transformations, JVM GC pauses, or slow shuffles. | Increase `rb2_slots` to absorb spikes; tune JVM GC (e.g., ZGC or G1GC); check Spark execution plan. |
| High `rb2_empty_stalls` + High `rb1_empty_stalls` (Parser side) | **Hadoop I/O Reader (Stage 1)** | Underpowered I/O reading (e.g., slow S3 network or disk latency). | Increase JVM read buffer size; use co-located storage or optimized S3 clients. |

---

### 5.2 Tuning Pipeline Options (Coding Around Stalls)

To optimize pipeline flow and reduce stall durations to near-zero, you can configure the following options in your Spark DataFrame reader:

#### 1. Input Buffer Size (`rb1_size`)
- **Default**: 64 KB (`65536`)
- **Optimization**: Set to **2MB - 8MB** (e.g., `2097152`).
- **Rationale**: Decompression engines (like `zlib-ng`) require sufficient input buffers to avoid starvation. Raising this allows the I/O thread to push large blocks, reducing the frequency of context switches between the JVM reader and the native parser.
- **Example**:
  ```scala
  spark.read
    .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
    .option("rb1_size", "2097152") // 2MB
    ...
  ```

#### 2. Output Slots Capacity (`rb2_slots`)
- **Default**: 1024 slots
- **Optimization**: Set to **4096 - 8192 slots** (e.g., `4096`).
- **Rationale**: Acts as a buffer to absorb downstream JVM GC pauses and scheduler jitters. When Spark is briefly blocked doing garbage collection, a larger slot pool allows the native thread to keep parsing records ahead instead of immediately halting due to a full queue.
- **Example**:
  ```scala
  spark.read
    .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
    .option("rb2_slots", "4096")
    ...
  ```

#### 3. CPU Core Allocation (`spark.task.cpus`)
- **Default**: 1 core per task
- **Optimization**: Set `spark.task.cpus` to **3**.
- **Rationale**: Since a single Fixate task utilizes three active execution contexts concurrently (Scala I/O reader thread + Odin parser thread + Spark task thread), scheduling them on a single CPU core causes massive OS context-switching overhead and CPU thrashing. Allocating 3 cores ensures each thread runs on its own physical execution unit.
- **Example**:
  ```scala
  val spark = SparkSession.builder()
    .config("spark.task.cpus", "3")
    .getOrCreate()
  ```

#### 4. Heap I/O Buffer Size
- **Default**: 64 KB
- **Optimization**: Set JVM-side read buffer arrays in `FixatePartitionReader.scala` to **512 KB** or larger.
- **Rationale**: Maximizes chunk sizes when reading from high-latency remote storage (S3/HDFS), reducing JNI and network round-trip overhead on the I/O thread.

