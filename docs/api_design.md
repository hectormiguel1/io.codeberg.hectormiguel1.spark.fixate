# Fixate: API Layers & Pipelined Architecture Design

This document defines the interface boundary, shared memory structures, and pipelined execution model for **Fixate**, a hyper-performance fixed-width/delimited parser bridging Apache Spark (Scala/JVM) and a bare-metal parsing engine (Odin).

---

## 1. High-Level Architecture & Spark Integration

Fixate integrates directly into the **Spark DataSource V2** API to provide compile-time optimizations, column pruning, and filter pushdown.

```mermaid
graph TD
    subgraph JVM ["Spark Executor Task JVM"]
        A["DataSourceReader (DSv2)"] -->|"1. Project / Filter"| B["Compile Schema & Config"]
        B -->|"2. Zero-Copy Pass"| C["Odin Engine Context"]
        D["Thread 1: Scala Reader"] -->|"3. Read Hadoop FS"| E["Ring Buffer 1: Raw Chunks"]
        F["WSCG Task Iterator"] -->|"6. Poll & Clone Row"| G["Ring Buffer 2: Output Rows"]
    end

    subgraph Odin ["Native Odin Space - Thread 2"]
        E -->|"4. zlib-ng Decompress (Local)"| H["Local Buffer"]
        H -->|"5. Line Identify, Slice & Write"| G
    end

    style D fill:#243a21,stroke:#4e9a43,stroke-width:2px
    style F fill:#243a21,stroke:#4e9a43,stroke-width:2px
    style C fill:#3e2d21,stroke:#d27b19,stroke-width:2px
    style G fill:#212e3e,stroke:#4a76a8,stroke-width:2px
    style E fill:#212e3e,stroke:#4a76a8,stroke-width:2px
```

### 1.1 DataSource V2 Execution Lifecycle
1. **Schema Specifications & Options:** The client defines the file scan schema via `spark.read.format("com.fixate").schema(userSchema).options(configs).load(path)`.
2. **Column Pruning & Filter Pushdown:** The DataSource implementation extends `SupportsPushDownRequiredColumns` and `SupportsPushDownFilters`. Before code generation, Spark resolves the final set of columns actually referenced by downstream operators.
3. **Schema Compilation:** Scala compiles this final pruned schema into a flat, binary blueprint layout, writing it directly to a Project Panama `MemorySegment` to pass to Odin.
4. **Task Execution:** Spark executors invoke the DataSource partition reader, which spawns the reading and parsing pipeline.

---

## 2. Pipelined Thread & Ring Buffer Model

To maximize throughput and prevent JVM garbage collection pauses, Fixate uses a lock-free, 2-stage pipelined architecture over shared off-heap memory.

### 2.1 The Two Ring Buffers

| Buffer | Producer | Consumer | Buffer Data Type | Description |
| :--- | :--- | :--- | :--- | :--- |
| **Ring Buffer 1 (Raw Chunks)** | Scala Thread 1 | Odin Thread 2 (Parser) | Raw compressed bytes | Receives compressed chunks directly from Hadoop filesystem streams. |
| **Ring Buffer 2 (Output Rows)** | Odin Thread 2 | Spark WSCG Thread | `OutputRowSlot` descriptors | Contains raw pointers and sizes of parsed Spark-format `UnsafeRow`s. |

### 2.2 Thread Management
* **Thread 1 (Scala Reader):**
  Spawns in Scala (or runs as a background task). It reads raw byte chunks using the Hadoop FileSystem API and writes them directly into Ring Buffer 1. It updates Ring Buffer 1's `write_ptr`. If Ring Buffer 1 is full, Thread 1 blocks/waits synchronously until Thread 2 consumes data and frees space. Once data is written, it calls the native notify function to signal the Odin Parser Thread if it was waiting.
* **Thread 2 (Odin Parser):**
  Spawns in native Odin during initialization. It runs in a loop, draining compressed chunks from Ring Buffer 1 (blocking if empty), decompressing them locally using **zlib-ng** into a thread-local buffer, scanning for line boundaries, slicing fixed-width records, and writing them into a pre-allocated pool of `UnsafeRow` structs. If Ring Buffer 2 is full (i.e. `write_ptr - read_ptr == capacity`), Thread 2 blocks/waits synchronously until Spark consumes rows and advances `read_ptr`. It then enqueues the row descriptors into Ring Buffer 2 and increments `write_ptr` (the parser index).
* **Spark Task Thread (Consumer):**
  The standard Spark executor thread executing WSCG. It blocks synchronously by polling Ring Buffer 2 in a yield/park loop until a row is available (i.e. `write_ptr > read_ptr`) or the `eof` flag is set. When a row is available, it reads the slot descriptor, clones the bytes to a JVM-managed off-heap memory slice, wraps it in Spark's `InternalRow` class, and directly updates `read_ptr` in the Panama memory region to advance it.

---

## 3. Shared Memory Layout & Zero-Downcall Interaction

To minimize Panama downcall transition overhead in the hot path, all ring buffer control pointers are exposed directly in the shared memory region.

### 3.1 Ring Buffer Control Header Layout

All ring buffers share a standard control header:

```
+---------------------------+---------------------------+---------------------------+-----------------------+
| capacity (i64) - Offset 0 | write_ptr (i64) - Offset 8| read_ptr (i64) - Offset 16| eof (i32) - Offset 24 |
+---------------------------+---------------------------+---------------------------+-----------------------+
```
* **Zero-Copy Off-Heap Control Pointers:** All pointers reside in the shared Panama memory region:
  - `write_ptr` (Offset 8): The parser index for the next unsafe row in the ring buffer. Written and advanced by the native Odin parser.
  - `read_ptr` (Offset 16): The last pointer read by Spark. Updated and advanced directly by the Scala code after copying the row's bytes.
  - `eof` (Offset 24): Set to `1` by Odin when all records are fully parsed and no more rows will ever be written.

### 3.2 Output Row Ring Buffer Slot Layout

Each slot in Ring Buffer 2 is a 16-byte descriptor representing a ready `UnsafeRow`:

```
+------------------------------------+------------------+------------------+
| address (uintptr/u64) - Offset 0   | size (i32) - 8   | padding (i32) -12|
+------------------------------------+------------------+------------------+
```

### 3.3 Zero-Downcall Consumption Flow (Scala Hot Path)
Because the headers and slots are in shared off-heap memory, Scala can consume rows without JNI/downcall overhead:

```mermaid
sequenceDiagram
    autonumber
    participant Spark as "Spark Executor Thread"
    participant Scala as "Scala DSv2 Connector"
    participant RB2 as "Output Row Ring Buffer (Off-Heap)"
    
    Spark->>Scala: next() (Check if row available)
    activate Scala
    loop Read pointer checks
        Scala->>RB2: Read read_ptr and write_ptr from Header
        alt read_ptr == write_ptr (Empty)
            Scala->>RB2: Read eof from Header
            alt eof == 1
                Scala-->>Spark: return false (EOF reached)
            else eof == 0
                Scala->>Scala: Thread.yield() or LockSupport.parkNanos(1000)
            end
        else read_ptr < write_ptr (Row Ready)
            Scala->>RB2: Read Slot at (read_ptr % capacity)
            RB2-->>Scala: return address, size
            Scala->>Scala: Clone bytes from address into JVM segment
            Scala->>Scala: Wrap clone in Spark's UnsafeRow
            Scala->>RB2: Volatile write read_ptr = read_ptr + 1
            Scala-->>Spark: return true (Row returned)
        end
    end
    deactivate Scala
```

---

## 4. C-ABI Interface Specification

The interop interface is exposed via the standard C calling convention (`proc "c"` and `@(export)`):

### 4.1 Data Structures

#### FieldDefinition
A recursive struct defining the schema coordinates. It aligns to exactly 48 bytes by storing decimal precision and scale within compiler padding:
```odin
FieldDefinition :: struct {
    type_code:      u8,                 // 0=String, 1=Int, 2=Long, 3=Struct, 4=Array, 5=Decimal
    precision:      u8,                 // Decimal precision (only for type_code = 5)
    scale:          u8,                 // Decimal scale (only for type_code = 5)
    _padding:       u8,                 // Remaining padding byte
    offset:         u32,                // Offset of this field in the parent record
    length:         u32,                // Length of this field in the parent record
    nested_fields:  [^]FieldDefinition, // Pointer to child fields for Struct types
    field_count:    u32,                // Number of child fields for Struct types
    array_element:  ^FieldDefinition,   // Element definition for Array types
    array_count:    u32,                // Fixed size of the array for Array types
}
```

#### EngineConfig
A configuration struct matching Spark options passed from the client:
```odin
EngineConfig :: struct {
    mode:                  u8,     // 0 = FAILFAST, 1 = PERMISSIVE, 2 = DROPMALFORMED
    blank_as_null:         bool,   // Parse space-only fields as null
    zero_numerics_as_null: bool,   // Parse numeric 0 as null
    encoding:              u8,     // 0 = UTF8, 1 = ASCII, 2 = LATIN1
    null_guard:            rawptr, // Pointer to null guard sentinel string
    null_guard_len:        i64,    // Length of null guard sentinel string (0 if none)
    corrupt_field_idx:     i32,    // Index of corrupt record field in schema (-1 if none)
    record_length:         i64,    // Total length for delimiter-less records (0 if delimited)
    skip_header_lines:     i32,    // Number of header lines to skip
    skip_trailer_lines:    i32,    // Number of trailer lines to skip
    header_field_idx:      i32,    // Index of header column (-1 if none)
    trailer_field_idx:     i32,    // Index of trailer column (-1 if none)
    record_type_col_idx:   i32,    // Index of record type column (-1 if none)
    header_indicator:      u8,     // Char matching header line
    trailer_indicator:     u8,     // Char matching trailer line
    data_indicator:        u8,     // Char matching data line
}
```

---

### 4.2 Control Functions

```odin
// 1. Initialize the entire engine pipeline and spawn Thread 2
fixate_initialize :: proc "c" (
    blueprint: ^FieldDefinition,
    header_blueprint: ^FieldDefinition,
    trailer_blueprint: ^FieldDefinition,
    config: ^EngineConfig,
    pool_capacity: i32,
    rb1_size: int,
    rb2_slots: int,
    delimiter: u8,
    arena_ptr: rawptr,
    arena_size: int,
    limit: i32,
    filter_count: i32,
    filters: ^FilterDefinition,
) -> rawptr // Returns opaque engine handle

// 2. Stop Thread 2 and free all allocated queues and row pools
fixate_destroy :: proc "c" (engine: rawptr)

// 3. Get the raw address of Ring Buffer 1 to write compressed data chunks
fixate_get_raw_buffer_address :: proc "c" (engine: rawptr) -> uintptr

// 4. Notify Odin that bytes have been written to Ring Buffer 1.
// Wakes up Thread 2 to continue decompression and parsing.
fixate_notify_pushed :: proc "c" (engine: rawptr)

// 5. Signal Odin that the input source has reached EOF.
// Thread 2 will process remaining data, then flag EOF in Ring Buffer 2.
fixate_signal_eof :: proc "c" (engine: rawptr)

// 6. Get the address of Ring Buffer 2 to poll and read parsed UnsafeRows
fixate_get_output_buffer_address :: proc "c" (engine: rawptr) -> uintptr
```

---

## 5. Parsing Modes & Malformed Record Handling

Fixate mirrors Apache Spark's JSON parser execution logic for error tolerance:

* **FAILFAST Mode (`mode = 0`):**
  If a record fails to match the expected record length (or contains invalid characters for Int/Long conversions), Odin flags an error state on the instance and sets `eof = 1` immediately, halting the parser. The Scala reader throws a `SparkException` upon seeing this state.
* **PERMISSIVE Mode (`mode = 1`):**
  Fields that fail to cast, or records with incorrect lengths, are set to `null` in the Output Row. If a corrupt record field index is configured (`corrupt_field_idx >= 0`), the raw record bytes are written directly to that field as a UTF-8 string.
* **DROPMALFORMED Mode (`mode = 2`):**
  If a record fails validation, it is discarded by Odin and never pushed to Ring Buffer 2.

---

## 6. Memory Management & Safety Rules

> [!IMPORTANT]
> **Row Cloning Requirement:**
> Because the native `UnsafeRow` instances are kept in a fixed-size ring pool managed by Odin, slots in the pool are recycled and overwritten as soon as Scala advances the `read_ptr` of Ring Buffer 2. Scala **must** clone the row bytes into its own off-heap memory segment before advancing the pointer.

> [!WARNING]
> **Buffer Sizing & Backpressure:**
> * If Ring Buffer 1 is full, the Scala reader thread must block/wait before pushing more data from Hadoop streams.
> * If Ring Buffer 2 is full, Thread 2 blocks until the Spark task thread reads and releases rows.

> [!TIP]
> **Decompression & Build Optimization:**
> * **Static Linking:** `zlib-ng` is compiled from source statically during the native build and linked directly into `libfixate_core.so` for simplified cluster deployment.
> * **Automatic Header Detection:** The decompressor in Odin is initialized with a window size of `47` (`15 + 32` for zlib/gzip auto-detection), allowing it to automatically parse both standard GZIP and raw zlib/deflate formats.
