# Project Fixate: Architectural & Technical Design Document

**Fixate** is a hyper-performance data-parsing ecosystem designed to process monolithic, fixed-width or delimited mainframe records at hardware-native speeds. It bypasses the serialization and object creation overheads of Apache Spark by utilizing a dual-layer approach:

1. **The Scala Spark Binding Layer (`fixate-spark`):** A custom **DataSource V2** connector that integrates with Spark's query planner to support column pruning and filter pushdown, managing off-heap shared memory buffers.
2. **The Odin Parsing Layer (`fixate-core`):** A bare-metal, unboxed parsing library written in **Odin** (compiled to a native `.so`/`.dll` library), executing SIMD-accelerated positional bit-slicing and line extraction over decompression streams powered by **zlib-ng**.

---

## 1. High-Level Ecosystem Topology

The diagram below maps the runtime lifecycle of a data record as it moves from storage through the pipelined engine and directly into Spark's internal memory representation:

```mermaid
graph TD
    A["Mainframe File (HDFS / S3)"] -->|"Hadoop FileSystem Stream"| B["Thread 1: Scala Reader"]
    B -->|"Compressed Bytes"| C["Ring Buffer 1: Raw Chunks"]
    C -->|"zlib-ng Decompress & SIMD Slice (Thread 2: Odin Parser)"| E["Pool: UnsafeRow Buffer Array"]
    E -->|"Enqueues pointer"| F["Ring Buffer 2: Output Rows"]
    F -->|"Spark Task Thread: next()"| G["Scala: Wrap Spark UnsafeRow"]
    G -->|"DataFrame DSL"| H["Downstream Spark Analytics Pipeline"]

    style B fill:#243a21,stroke:#4e9a43,stroke-width:2px
    style G fill:#243a21,stroke:#4e9a43,stroke-width:2px
    style C fill:#212e3e,stroke:#4a76a8,stroke-width:2px
    style F fill:#212e3e,stroke:#4a76a8,stroke-width:2px
    style E fill:#3e2d21,stroke:#d27b19,stroke-width:2px
```

---

## 2. Scala Spark Binding Layer (fixate-spark)

The Scala binding layer uses the **Spark DataSource V2 (DSv2)** API. This allows Fixate to hook directly into Spark's catalyst optimizer, ensuring that only the fields required by the query are parsed.

### 2.1 DataSource V2 Reader Class Structure

The DataSource V2 connector is structured as follows:

```mermaid
classDiagram
    class FixateDataSource {
        +getTable(options: CaseInsensitiveStringMap) : Table
    }

    class FixateTable {
        +newScanBuilder(options: CaseInsensitiveStringMap) : ScanBuilder
    }

    class FixateScanBuilder {
        +pruneColumns(requiredSchema: StructType) : void
        +pushFilters(filters: Array) : Filter[]
        +build() : Scan
    }

    class FixateScan {
        +toBatch() : Batch
    }

    class FixateBatch {
        +planInputPartitions() : InputPartition[]
        +createReaderFactory() : PartitionReaderFactory
    }

    class FixatePartitionReaderFactory {
        +createReader(partition: InputPartition) : PartitionReader
    }

    class FixatePartitionReader {
        -engineHandle : Pointer
        -scalaReaderThread : Thread
        +next() : boolean
        +get() : InternalRow
        +close() : void
    }

    FixateDataSource ..> FixateTable : Creates
    FixateTable ..> FixateScanBuilder : Creates
    FixateScanBuilder ..> FixateScan : Creates
    FixateScan ..> FixateBatch : Creates
    FixateBatch ..> FixatePartitionReaderFactory : Creates
    FixatePartitionReaderFactory ..> FixatePartitionReader : Creates
```

### 2.2 Column Pruning & Filter Pushdown Lifecycle
1. **Resolution:** During planning, Spark resolves which columns are required by downstream operations (e.g., `df.select("col1", "col3")`).
2. **Pushdown:** Spark calls `pruneColumns` on `FixateScanBuilder`, passing the pruned `StructType` schema. Filters are evaluated via `pushFilters`.
3. **Execution Schema Compilation:** The fields in the pruned schema are ordered, and their byte offsets, lengths, and type codes are compiled into a flat blueprint segment.

---

## 3. The Odin Parsing Layer (fixate-core)

The Odin layer handles raw decompression, record identification, type casting, and null conversions.

### 3.1 Pipelined Execution Model

Odin coordinates work across two threads to isolate IO bottleneck from parsing/decompression bottleneck:

* **IO Stage (Thread 1 Context):**
  Scala reads compressed chunks (e.g., `.gz` format) from the Hadoop input stream and writes them directly to Ring Buffer 1. If Ring Buffer 1 is full, Thread 1 blocks/waits synchronously. It updates Ring Buffer 1's `write_ptr` directly in the Panama memory region and calls the notification handler `fixate_notify_pushed` to alert Thread 2.
* **Decompression & Parsing Stage (Thread 2: Parser):**
  Spawned by Odin during initialization. It monitors Ring Buffer 1, blocking synchronously if empty. When data is available, it decompresses the chunks locally using **zlib-ng** into a thread-local buffer, scans for record boundaries, parses the fields, and formats them into the Spark `UnsafeRow` layout. If Ring Buffer 2 is full (i.e. `write_ptr - read_ptr == capacity`), Thread 2 blocks synchronously until Spark consumes rows and advances `read_ptr`. It then enqueues the row descriptors into Ring Buffer 2 and advances the `write_ptr` (the parser index) in the Panama memory region.

```mermaid
graph LR
    subgraph IO ["IO Stage (Thread 1)"]
        A["Hadoop FS Stream"] -->|"Write"| B["Ring Buffer 1: Raw Chunks"]
    end

    subgraph Parser ["Parser Stage (Thread 2)"]
        B -->|"Read"| C["zlib-ng Decompressor"]
        C -->|"Decompressed Bytes"| D["Record Demarcation & Slicing"]
        D -->|"Record Bytes"| E["Casting & Null Guarding"]
        E -->|"Field Extraction"| F["UnsafeRow Writer"]
        F -->|"Register pointer"| G["Ring Buffer 2: Output Rows"]
    end
```

### 3.2 Record Demarcation
- **Delimited Mode:** If `record_length == 0` in `EngineConfig`, Odin scans for the specified `delimiter` (e.g. `\n`) to identify records.
- **Delimiter-less Mode:** If `record_length > 0`, Odin parses contiguous blocks of exactly `record_length` bytes.

---

## 4. Advanced Native-Layer Optimizations

To push record throughput to hardware boundaries, the native parsing loop is optimized with two major architectural features:

### 4.1 Dynamic SIMD CPU Target Dispatching
Because the library is shipped inside a JAR that runs across heterogeneous clusters, compiling the entire library with AVX2/AVX-512 compiler flags would crash legacy CPUs with Illegal Instruction errors (`SIGILL`).
- **Compile-Time Target Attributes**: We compile the base library targeting a baseline `x86_64` architecture (guaranteeing SSE2 compatibility). We isolate the AVX2 search path inside `char_search_avx2` and annotate it with `@(enable_target_feature = "avx2")`. This instructs the LLVM compiler backend to generate optimized 256-bit AVX2 vector instructions (e.g. `vpcmpeqb`, `vpmovmskb`, and `vinserti128` using `%ymm` registers) specifically for that procedure.
- **Runtime Dispatching**:
  At runtime, the dispatcher checks the CPU features using `info.cpu_features()` from `core:sys/info`:
  ```mermaid
  graph TD
      Dispatch[char_search_dispatch] --> Check{AVX2 present in cpu_features?}
      Check -->|Yes| AVX2[char_search_avx2 / 256-bit SIMD]
      Check -->|No| SSE2[char_search_sse2 / 128-bit SIMD]
  ```

### 4.2 Zero-Trim Numeric Parsing
In standard CSV/text parsers, fields are trimmed (to remove spaces/tabs) before parsing them into integers, incurring multiple sweeps over the memory slice.
- **Zero-Trim Happy Path**:
  We implemented padding-aware fast parsers (`parse_int_fast` and `parse_long_fast`). They skip leading spaces and accumulate digits in a single pass. 
  The engine passes raw untrimmed record slices directly to the parsers.
  If parsing succeeds (covering $>99.9\%$ of valid numeric records), the trimming phase is bypassed entirely.
  If parsing fails, the engine falls back to `trim_space_bytes` to check if the field is a valid null value (e.g., blank or matching a null guard).

---

## 5. Spark Decimal & BigDecimal Support

Fixate supports Spark SQL's `DecimalType` using two memory layout models:

### 5.1 ABI-Safe Layout Integration
To support decimal precision and scale without breaking the 48-byte binary layout of `FieldDefinition`, we mapped `precision` and `scale` inside the 3 bytes of compiler alignment padding between `type_code` (1 byte) and `offset` (4 bytes):
```
+-------------------+--------------------+-----------------+-----------------+------------------------+
| type_code (1 byte)| precision (1 byte) | scale (1 byte)  | padding (1 byte)| offset (4 bytes)       |
+-------------------+--------------------+-----------------+-----------------+------------------------+
```
This preserves the binary layout offsets for all subsequent fields and satisfies Java Project Panama's structure assertions without shifting memory addresses.

### 5.2 Decimal Serialization Layouts

```mermaid
graph TD
    Decimal[Parse Decimal String] --> Precision{Precision <= 18?}
    Precision -->|Yes: Compact| Inline[Serialize Inline as Scaled Long]
    Precision -->|No: Large| OutOfLine[Convert to Java BigInteger bytes]
    OutOfLine --> VarLen[Write bytes to variable-length section]
    VarLen --> FixedSlot[Write offset + length pointer to fixed slot]
```

- **Compact Decimals (Precision $\le$ 18)**:
  Parsed into a scaled `i64` unscaled value and written inline into the 8-byte fixed-width slot:
  `row_writer_write_long(writer, col_idx, unscaled_i64)`.
- **Large Decimals (Precision $>18$)**:
  Parsed into a scaled `i128` unscaled value. The value is converted into a big-endian two's-complement byte array (matching Java's `BigInteger.toByteArray()`), written to the variable-width section, and referenced by an 8-byte pointer (offset in upper 32-bits, length in lower 32-bits) in the fixed slot.

---

## 6. End-to-End Execution Sequence

This sequence diagram traces how data moves through the pipeline from a file on HDFS/S3 to a row consumed by Spark:

```mermaid
sequenceDiagram
    autonumber
    participant Spark as "Spark Task Thread"
    participant Scala as "Scala PartitionReader"
    participant Thread1 as "Scala Reader (Thread 1)"
    participant Odin2 as "Odin Parser (Thread 2)"
    participant RB as "Shared Ring Buffers"

    Note over Scala, Odin2: Engine Initialized (Queues and Thread 2 spawned)

    par Thread 1 Loop
        Thread1->>Thread1: Read compressed block from Hadoop FS
        Thread1->>RB: Write raw chunk to Ring Buffer 1
        Thread1->>Odin2: Notify via fixate_notify_pushed()
    and Thread 2 Loop
        Odin2->>RB: Read compressed block from Ring Buffer 1
        Odin2->>Odin2: Decompress locally via zlib-ng
        Odin2->>Odin2: Identify record boundaries (SIMD Dispatch)
        Odin2->>Odin2: Parse and cast fields (Zero-Trim & Decimals)
        alt Record is valid
            Odin2->>Odin2: Write fields to UnsafeRow pool
            Odin2->>RB: Enqueue UnsafeRow slot descriptor to Ring Buffer 2
        else Record is malformed
            alt Mode is FAILFAST
                Odin2->>RB: Set error flag & eof = 1, abort Thread 2
            else Mode is PERMISSIVE
                Odin2->>Odin2: Null-fill fields, write raw line to corrupt column
                Odin2->>RB: Enqueue UnsafeRow slot descriptor to Ring Buffer 2
            else Mode is DROPMALFORMED
                Odin2->>Odin2: Discard record, do not push to Ring Buffer 2
            end
        end
    end

    Spark->>Scala: next() (Request row)
    activate Scala
    loop Poll Ring Buffer 2
        Scala->>RB: Read read_ptr and write_ptr
        alt Row ready
            RB-->>Scala: return UnsafeRow pointer & size
            Scala->>Scala: Clone row bytes to JVM off-heap segment
            Scala->>RB: Advance read_ptr of Ring Buffer 2
            Scala-->>Spark: return true (Row available)
        else Empty
            Scala->>RB: Check eof and error flags
            alt eof == 1
                alt Error flagged
                    Scala-->>Spark: Throw SparkException (FAILFAST error)
                else No error
                    Scala-->>Spark: return false (EOF reached)
                end
            else eof == 0
                Scala->>Scala: Thread.yield() or LockSupport.parkNanos(1000)
            end
        end
    end
    deactivate Scala

    Spark->>Scala: get() (Retrieve row)
    Scala-->>Spark: return InternalRow (wrapped clone)
```
