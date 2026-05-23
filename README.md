# Fixate Spark: High-Performance Off-Heap Fixed-Width & Delimited Reader

Fixate is a high-performance Apache Spark DataSource for parsing delimited and fixed-width files. It bypasses JVM heap overhead and GC latency by executing file decompression and binary parsing in a native **Odin** engine. Native records are serialized directly into Spark's binary **UnsafeRow** format off-heap, then mapped into the JVM with zero-copy via Java **Project Panama** (Foreign Function & Memory API).

---

## High-Level Architecture

The diagrams below illustrate the system design, showing how data flows from compressed files to Spark's internal Catalyst execution engine with zero JVM heap allocations.

### System Diagram

```mermaid
graph TD
    subgraph JVM [JVM / Spark Executor]
        Spark[Catalyst Execution Engine]
        Panama[Java Project Panama / FFM API]
        Loader[NativeLibLoader.scala]
    end

    subgraph Off-Heap Memory [Off-Heap Arena]
        RB1[Ring Buffer 1: Raw Compressed GZIP]
        RB2[Ring Buffer 2: Output Row Queue]
        Slots[OutputRowSlot Array]
    end

    subgraph Native [Odin Native Shared Library]
        Engine[EngineInstance / main.odin]
        Decompress[zlib-ng / zlib_decompress.odin]
        SIMD[char_search.odin / SIMD Dispatch]
        Writer[unsafe_row.odin / UnsafeRow Writer]
    end

    File[(GZ / CSV / Fixed-Width File)] -->|NIO Direct Channel| RB1
    RB1 -->|Read by| Decompress
    Decompress -->|Uncompressed Stream| Engine
    Engine -->|Delimiter Scan| SIMD
    Engine -->|Zero-Trim Serialize| Writer
    Writer -->|Serialize directly into slot memory| RB2
    RB2 -->|Offset/Length Metadata| Slots
    Slots -->|Mapped via MemorySegment| Panama
    Panama -->|Direct InternalRow mapping| Spark
```

### Parsing Pipeline Sequence

```mermaid
sequenceDiagram
    participant S as Spark Task
    participant J as Panama Wrapper
    participant E as Native Engine
    participant D as zlib-ng Decompressor
    participant W as UnsafeRow Writer

    S->>J: fixate_initialize(blueprint, config)
    J->>E: Allocate Arena & Initialize Ring Buffers
    S->>J: Push compressed bytes to DirectBuffer (RB1)
    J->>E: fixate_notify_pushed()
    E->>D: Decompress staging chunk
    D-->>E: Uncompressed Byte Stream
    E->>E: SIMD Delimiter Scan (AVX2/SSE2 dispatch)
    E->>W: Parse Record (Zero-Trim)
    W->>W: Serialize directly to UnsafeRow layout in RB2
    E-->>J: Enqueue OutputRowSlot (address, size)
    J-->>S: InternalRow mapping (Zero-Copy)
```

---

## Project Structure & Module Implementations

The project is split into two modules: the native parser core (`fixate-core`) and the Spark integration library (`fixate-spark`).

```text
├── fixate-core/                # Native shared library written in Odin
│   ├── src/
│   │   ├── blueprint.odin      # Struct definitions mapping schemas off-heap
│   │   ├── char_search.odin    # SIMD AVX2/SSE2 runtime CPU feature dispatching
│   │   ├── decimal_parser.odin # Fast padding-aware decimal and BigInteger parsers
│   │   ├── main.odin           # Core engine entry points (init, destroy, buffers)
│   │   ├── main_test.odin      # Native unit test suite
│   │   ├── parser_thread.odin  # Threaded decompression and parsing scheduler
│   │   ├── ring_buffer.odin    # Thread-safe ring buffer layout definitions
│   │   ├── unsafe_row.odin     # Binary Spark UnsafeRow layout serializer
│   │   └── writer_helpers.odin # Zero-Trim fast parsing and field serialization
│   └── Makefile                # Native build configuration
│
└── fixate-spark/               # Scala Spark DataSource implementation
    ├── src/
    │   ├── main/
    │   │   ├── resources/
    │   │   │   └── natives/    # Multi-architecture native libraries
    │   │   └── scala/
    │   │       └── com/fixate/
    │   │           ├── DataSource.scala        # Spark DataSource V2 interface
    │   │           ├── Layouts.scala           # Panama schema layouts
    │   │           ├── NativeLibLoader.scala   # Dynamic OS/Arch resolver
    │   │           └── FixatePartitionReader.scala # Off-heap schema compiler
    │   └── test/
    └── pom.xml                 # Maven build configuration
```

---

## Module Technical Reference (Odin Engine)

### 1. `main.odin`
Defines the boundary interface exported to Java Project Panama. It exposes memory requirements (`fixate_get_required_memory_size`), engine initialization (`fixate_initialize`), destruction safety (`fixate_destroy`), and memory addresses for buffer transfers.

### 2. `char_search.odin` (SIMD Dispatcher)
To keep the binary portable while achieving maximum scanning speeds, the search uses procedure-level target attributes. 
- `@(enable_target_feature = "avx2") char_search_avx2`: Uses 32-lane vector comparison (`simd.u8x32`) to look for line delimiters. It extracts sign bits to form a `u32` bitmask and computes index offsets via `intrinsics.count_trailing_zeros`.
- `char_search_sse2`: Uses 16-lane vector comparison (`simd.u8x16`) for older `x86_64` processors.
- At runtime, `char_search_dispatch` inspects the processor's capability flags using the `core:sys/info` package and dynamically chooses the optimal execution path.

### 3. `writer_helpers.odin` (Zero-Trim Parsing)
Traditional parsers trim whitespace boundaries before converting numbers, which requires scanning string bytes twice and slicing strings.
Fixate implements **Zero-Trim** numeric parsing:
- `parse_int_fast` and `parse_long_fast` skip leading spaces and accumulate digits in a single pass.
- Fields are processed directly from raw records without trimming first. Trimming and null checks are only executed as a fallback if the parser fails, eliminating all parsing overhead for correct numeric columns.

### 4. `unsafe_row.odin` & `decimal_parser.odin` (Serialization)
Writes binary Catalyst-compliant records directly into off-heap slots:
- **Primitives**: Cast and written inline into fixed-width slots.
- **Strings**: Copied into variable-length space with optional Latin-1 to UTF-8 translation.
- **Decimals**: Compact decimals (precision $\le 18$) are written inline as scaled 64-bit longs. Large decimals (precision $> 18$) are parsed as `i128` values, serialized to big-endian two's-complement byte arrays (Java `BigInteger` format), and stored in the variable-length section.

---

## Universal JAR Packaging & Cross-Compilation

`NativeLibLoader.scala` dynamically resolves operating systems and architectures at runtime, loading target-specific libraries from the JAR:
- **Linux x86_64**: `natives/linux_x64/libfixate_core.so`
- **Linux ARM64**: `natives/linux_arm64/libfixate_core.so`
- **Windows x86_64**: `natives/windows_x64/fixate_core.dll`

The root Makefile compiles all available native targets if their toolchains are present:

### Compilation Guide

#### Local Build & Copy
Builds the native library for the host OS and copies it into resources:
```bash
make build-scala
```

#### Linux ARM64 Cross-Compile (Requires `aarch64-linux-gnu-gcc`)
```bash
make -C fixate-core libfixate_core_arm64.so
```

#### Windows x64 Cross-Compile (Requires `x86_64-w64-mingw32-gcc`)
```bash
make -C fixate-core fixate_core.dll
```

---

## Testing & Benchmarks

### Native Unit Tests
Run the native test suite (including SIMD search, ring buffer math, and decimal serialization tests):
```bash
make test-native
```

### Spark Integration Tests
Run Spark DataFrame tests (on JDK 21):
```bash
make test-scala
```

### Performance Benchmarks
To compare the Panama DataSource against naive Spark substring parsing:
```bash
make benchmark BENCHMARK_SIZE=0.5
```
