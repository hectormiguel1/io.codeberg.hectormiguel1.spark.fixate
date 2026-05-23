# Fixate — High-Performance Fixed-Width Spark Reader

Fixate is an Apache Spark **DataSource V2** connector that reads fixed-width (and newline-delimited) files at near-bare-metal throughput. All decompression and record parsing runs inside a native **Odin** shared library. Parsed rows are serialized directly into Spark's binary **UnsafeRow** format in off-heap memory and handed back via Java **Project Panama** with zero copy.

---

## Table of Contents

1. [Architecture Overview](#architecture-overview)
2. [Threading Model](#threading-model)
3. [Off-Heap Memory Layout](#off-heap-memory-layout)
4. [DataSource V2 Class Flow](#datasource-v2-class-flow)
5. [Supported Spark Types](#supported-spark-types)
6. [Schema Definition & Column Mapping](#schema-definition--column-mapping)
7. [Query Pushdowns](#query-pushdowns)
8. [Reader Options](#reader-options)
9. [Null Handling](#null-handling)
10. [Parse Modes](#parse-modes)
11. [Build Instructions](#build-instructions)
12. [Testing](#testing)
13. [Performance Benchmark](#performance-benchmark)
14. [Known Limitations](#known-limitations)

---

## Architecture Overview

```mermaid
%%{init: {'theme':'dark'}}%%
flowchart TD
    FS["Hadoop FileSystem\n(local / HDFS / S3 / GCS)"]:::blue
    BGReader["FixateBackgroundReader\nScala daemon thread\nreads io_buffer_size chunks"]:::green
    RB1["Ring Buffer 1\noff-heap compressed bytes\nPanama Arena"]:::blue
    NativeEngine["Native Odin Engine\nruns on Spark task thread\nvia fixate_next_rows downcall"]:::orange
    ZLIB["zlib-ng\nstatically linked\nauto GZIP/zlib detection"]:::orange
    SIMD["SIMD Delimiter Scanner\nAVX2 → SSE2 → scalar\nchosen at init"]:::orange
    Parser["Field Parser\nzero-trim int/long\ndecimal i64/i128 fast path\nUnsafeRow serialization"]:::orange
    BatchBuf["4 MB Batch Row Buffer\noff-heap UnsafeRow bytes"]:::blue
    SparkTask["Spark Task Thread\nFixatePartitionReader.next()\nreusableRow.pointTo — zero copy"]:::green
    Catalyst["Catalyst Execution Engine\nWhole-Stage Code Generation"]:::green

    FS --> BGReader
    BGReader -->|"writes compressed bytes\natomic write_ptr"| RB1
    RB1 --> NativeEngine
    NativeEngine --> ZLIB
    NativeEngine --> SIMD
    NativeEngine --> Parser
    Parser --> BatchBuf
    BatchBuf -->|"(addr, size) array\nisTrivial Panama downcall"| SparkTask
    SparkTask --> Catalyst

    classDef green fill:#243a21,stroke:#4e9a43,color:#e6e6e6
    classDef blue  fill:#212e3e,stroke:#4a76a8,color:#e6e6e6
    classDef orange fill:#3e2d21,stroke:#d27b19,color:#e6e6e6
```

### Key design principles

- **Single off-heap arena.** The entire memory footprint for one partition reader — the ring buffer, decompressor scratch, row buffers, blueprint trees, and filter tables — lives in one Panama `Arena.allocate(size, 64)` call. The native engine never calls `malloc`/`free` during parsing.
- **Batch pull API.** The Spark task thread calls `fixate_next_rows(engine, 2048, ptrArray, sizeArray)` and receives up to `MAX_BATCH_SIZE` (2048) UnsafeRow pointers per downcall. The downcall is annotated `Linker.Option.isTrivial()` — no GC safepoint transition, no stop-the-world overhead.
- **SIMD delimiter scanning.** The Odin engine selects AVX2 (32-byte vectors) or SSE2 (16-byte vectors) at initialization based on CPU feature flags, with a scalar fallback for tail bytes.
- **Zero-trim numeric parsing.** Integer and long parsers skip leading spaces and accumulate digits in one pass, avoiding an explicit whitespace-strip phase for well-formed numeric fields.
- **zlib-ng decompression.** Statically linked. Initialized with `windowBits = 47` (= 15 + 32) for automatic GZIP/zlib/deflate header detection.

---

## Threading Model

```mermaid
%%{init: {'theme':'dark'}}%%
sequenceDiagram
    participant S  as Spark Task Thread
    participant BG as FixateBackgroundReader (daemon)
    participant RB as Ring Buffer 1 (off-heap)
    participant OE as Native Odin Engine

    S->>S: new FixatePartitionReader(ctx)
    S->>OE: fixate_initialize(blueprint, config, arena)
    S->>BG: backgroundReader.start()
    activate BG
    BG->>RB: MemorySegment.copy(chunk → rb1_data)\nwritePtr += n
    BG->>OE: fixate_notify_pushed() [sema_post]

    loop batch pull
        S->>OE: fixate_next_rows(engine, 2048, ptrs, sizes)
        OE->>RB: read compressed bytes [readPtr advance]
        OE->>OE: zlib-ng decompress → local_buf
        OE->>OE: SIMD scan for delimiter
        OE->>OE: parse fields → UnsafeRow in batch_row_buffer
        OE-->>S: returns row count (or -2 if stalled)
        alt stalled (RB1 empty, no EOF)
            S->>OE: fixate_wait_for_data() [sema_wait]
            BG->>RB: write more bytes
            BG->>OE: fixate_notify_pushed()
        end
        S->>S: reusableRow.pointTo(addr, size) — zero copy
    end

    BG->>OE: fixate_signal_eof()
    deactivate BG
    S->>OE: fixate_destroy(engine)
    S->>S: arena.close()
```

**Thread 1 (FixateBackgroundReader):** Opens the Hadoop `FSDataInputStream` and reads in `io_buffer_size`-byte chunks (default 4 MB). Writes into Ring Buffer 1 using `MemorySegment.copy` with wrap-around logic. When Ring Buffer 1 is full, parks for 100 microseconds and retries, recording stall count and total stall time in the RB1 header for telemetry. Calls `fixate_notify_pushed` (semaphore post) after each write. On EOF or exception, calls `fixate_signal_eof`.

**Spark task thread:** Calls `fixate_next_rows` in a tight loop. The native engine runs cooperatively on this thread — it drains Ring Buffer 1, decompresses, scans boundaries, parses fields, and fills the 4 MB batch buffer, then returns. If Ring Buffer 1 is empty and EOF is not yet signaled, the engine returns `-2`; the Scala layer then calls `fixate_wait_for_data` (semaphore wait) before retrying. On success, `reusableRow.pointTo(null, addr, size)` gives Spark a zero-copy view into the off-heap batch buffer.

---

## Off-Heap Memory Layout

```mermaid
%%{init: {'theme':'dark'}}%%
block-beta
    columns 3
    block:engine["EngineInstance\n+ EngineConfig copy"]:1
    block:blueprint["FieldDefinition tree\n(blueprint)"] :1
    block:rb1hdr["RB1 Control Header\n(capacity/write_ptr/read_ptr/eof/stalls)"]:1
    block:rb1data["Ring Buffer 1 Data\nrb1_size bytes\n(compressed input)"] :1
    block:rb1tmp["RB1 Temp Buffer\nrb1_size bytes\n(wrap-around contiguous read)"]:1
    block:localbuf["Local Decomp Buffer\n1 MB"]:1
    block:rowbuf["Row Buffer\nmax_row_size + 64 KB\n(single-row scratch)"]:1
    block:batchbuf["Batch Row Buffer\n4 MB\n(UnsafeRow bytes)"]:1
    block:sched["ParseSchedule\nflat instruction array"]:1
    block:filter["Filter Definitions\n(if pushed)"]:1
    block:trailer["Trailer Pool\n(if skip_trailer_lines > 0)"]:1
    block:cycles["Col Cycles Array\nu64 × field_count"]:1
```

### Ring Buffer 1 header (cache-line padded)

```mermaid
%%{init: {'theme':'dark'}}%%
packet-beta
    0-7: "capacity (i64)"
    8-15: "write_ptr (i64) — Thread 1"
    16-63: "_pad1 (48 bytes)"
    64-71: "read_ptr (i64) — Odin"
    72-127: "_pad2 (56 bytes)"
    128-131: "eof (i32)"
    132-135: "_padding"
    136-143: "full_stalls_count (i64)"
    144-151: "full_stalls_time_ns (i64)"
```

`write_ptr` and `read_ptr` are separated by a full cache line (64 bytes of padding each) to prevent false sharing between the Scala writer thread and the Odin reader. Both are monotonically increasing byte counters; modular index is `ptr % capacity`.

---

## DataSource V2 Class Flow

```mermaid
%%{init: {'theme':'dark'}}%%
classDiagram
    direction TB

    class FixateDataSource:::green {
        +inferSchema() throws IAE
        +getTable(schema, props) FixateTable
        +supportsExternalMetadata() true
    }

    class FixateTable:::green {
        +schema StructType
        +capabilities BATCH_READ
        +newScanBuilder(options) FixateScanBuilder
    }

    class FixateScanBuilder:::green {
        -prunedSchema StructType
        -limitValue Int
        -pushedFilters Array~Filter~
        -pushedAgg Option~FixateAggSpec~
        +pruneColumns(required)
        +pushLimit(n) false
        +pushFilters(filters) unsupported[]
        +pushAggregation(agg) Boolean
        +build() FixateScan
    }

    class FixateScan:::green {
        +readSchema() pruned or agg partial
        +toBatch() FixateBatch
        +supportedCustomMetrics() 9 metrics
    }

    class FixateBatch:::green {
        +planInputPartitions() one per file
        +createReaderFactory() FixatePartitionReaderFactory
    }

    class FixatePartitionReaderFactory:::green {
        +createReader(partition) FixatePartitionReader
    }

    class FixatePartitionReader:::green {
        -arena Arena
        -engineHandle MemorySegment
        -reusableRow UnsafeRow
        -backgroundReader FixateBackgroundReader
        +next() Boolean
        +get() InternalRow
        +close()
        +currentMetricsValues()
    }

    class FixateBackgroundReader:::green {
        -readerThread Thread daemon
        +start()
        +stop()
        +getAndResetBytesRead() Long
    }

    class NativeOdinEngine:::orange {
        fixate_initialize()
        fixate_next_rows()
        fixate_set_aggregates()
        fixate_destroy()
    }

    FixateDataSource --> FixateTable
    FixateTable --> FixateScanBuilder
    FixateScanBuilder --> FixateScan
    FixateScan --> FixateBatch
    FixateBatch --> FixatePartitionReaderFactory
    FixatePartitionReaderFactory --> FixatePartitionReader
    FixatePartitionReader --> FixateBackgroundReader
    FixatePartitionReader --> NativeOdinEngine

    classDef green fill:#243a21,stroke:#4e9a43,color:#e6e6e6
    classDef orange fill:#3e2d21,stroke:#d27b19,color:#e6e6e6
```

---

## Supported Spark Types

`FixateSchemaCompiler` translates each Spark `DataType` into a native `FieldDefinition`. Any type not in the table below throws `UnsupportedOperationException` at scan-initialization time.

| Spark Type | Native Code | Stored as | Notes |
|---|---|---|---|
| `StringType` | 0 | UTF-8 bytes (var-len section) | Latin-1 → UTF-8 expansion when `encoding=ISO-8859-1` |
| `IntegerType` | 1 | inline `i32` in fixed slot | Zero-trim fast parse |
| `LongType` | 2 | inline `i64` in fixed slot | Zero-trim fast parse |
| `StructType` | 3 | nested UnsafeRow bytes | Recursively compiled |
| `ArrayType` | 4 | UnsafeArrayData bytes | Fixed element count; `array_count` metadata required |
| `DecimalType(p,s)` | 5 | p ≤ 18: inline `i64`; p > 18: BigInteger bytes (var-len) | See decimal fast-path below |
| `BooleanType` | 6 | inline `i32` (0 or 1) | Custom `true_value` via field metadata |
| `DoubleType` | 7 | inline `f64` | `strconv.parse_f64` |
| `FloatType` | 8 | inline `f32` | `strconv.parse_f64`, cast to f32 |
| `ShortType` | 9 | inline `i16` | Bounds-checked integer |
| `ByteType` | 10 | inline `u8` | Bounds-checked integer |
| `DateType` | 11 | inline `i32` (epoch-days) | **Not wired in FixateSchemaCompiler** — throws UnsupportedOperationException |
| `TimestampType` | 12 | inline `i64` (epoch-µs) | **Not wired in FixateSchemaCompiler** — throws UnsupportedOperationException |

**Boolean parsing rules.** A field is `true` if (after whitespace trimming):
- The trimmed value exactly matches the string in schema metadata key `true_value`.
- Or it is `true` / `TRUE` (case-insensitive, 4 characters).
- Or it is one of the single characters `T`, `t`, `Y`, `y`, or `1`.

---

## Schema Definition & Column Mapping

Fixate **requires** an explicit schema. `FixateDataSource.inferSchema` always throws `IllegalArgumentException`. Supply the schema via `.schema(...)`.

### Metadata keys per field

| Key | Type | Description |
|---|---|---|
| `offset` | `Long` | Byte offset within the record. Omit to use cumulative auto-offset from preceding fields. |
| `length` | `Long` | Byte length of this field. Required for all leaf fields (or use `col.<name>.length` option). |
| `array_count` | `Long` | Number of fixed elements in an `ArrayType` field. Required. |
| `element_length` | `Long` | Byte length of each array element. Required for arrays. |
| `true_value` | `String` | Custom string that evaluates to `true` for `BooleanType` fields. |

### Example

```scala
import org.apache.spark.sql.types._

val schema = new StructType()
  .add("id",     LongType,   nullable = true,
       new MetadataBuilder().putLong("offset", 0).putLong("length", 10).build())
  .add("name",   StringType, nullable = true,
       new MetadataBuilder().putLong("offset", 10).putLong("length", 30).build())
  .add("amount", DecimalType(15, 4), nullable = true,
       new MetadataBuilder().putLong("offset", 40).putLong("length", 15).build())

spark.read
  .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
  .schema(schema)
  .option("record_length", "55")
  .load("/data/input/*.gz")
```

Field lengths can also be supplied as reader options when modifying the schema is inconvenient:

```scala
spark.read
  .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
  .schema(schema)
  .option("col.id.length", "10")
  .option("col.name.length", "30")
  .load(path)
```

When both metadata and `col.<name>.length` are present, **metadata takes precedence**.

---

## Query Pushdowns

```mermaid
%%{init: {'theme':'dark'}}%%
flowchart TD
    Query["Spark query plan"]:::green
    PruneQ{"Column pruning\npossible?"}:::green
    Prune["pruneColumns()\nOnly requested columns\ncompiled into blueprint"]:::green
    LimitQ{"LIMIT\npushed?"}:::green
    Limit["pushLimit(n)\nEngine stops after n records\nSpark re-checks as safety net"]:::green
    FilterQ{"Filter on top-level\nString / Int / Long?"}:::green
    Filter["pushFilters()\nEqualTo, LessThan, LessThanOrEqual\nGreaterThan, GreaterThanOrEqual\npassed to native FilterDefinition"]:::green
    FilterFB["Unsupported filters\nreturned to Spark"]:::green
    AggQ{"Global aggregate\nno GROUP BY\nno pushed filters?"}:::green
    Agg["pushAggregation()\nCOUNT★, COUNT(col), SUM, MIN, MAX\nEngine accumulates; one partial row/partition\nSpark merges across partitions"]:::green
    AggFB["Aggregation stays\nin Spark"]:::green
    Scan["FixateScan\n(build)"]:::green

    Query --> PruneQ
    PruneQ -->|yes| Prune
    PruneQ -->|no| Scan
    Prune --> LimitQ
    LimitQ -->|yes| Limit
    LimitQ -->|no| FilterQ
    Limit --> FilterQ
    FilterQ -->|supported| Filter
    FilterQ -->|unsupported| FilterFB
    Filter --> AggQ
    FilterFB --> AggQ
    AggQ -->|"accepted\n(no filters pushed)"| Agg
    AggQ -->|"declined\n(filters present or unsupported)"| AggFB
    Agg --> Scan
    AggFB --> Scan

    classDef green fill:#243a21,stroke:#4e9a43,color:#e6e6e6
```

`FixateScanBuilder` implements four DSv2 pushdown interfaces:

| Interface | Behaviour |
|---|---|
| `SupportsPushDownRequiredColumns` | Only columns referenced by the query are compiled into the native blueprint and parsed. |
| `SupportsPushDownLimit` | The limit value is forwarded to the native engine. `pushLimit` returns `false` so Spark re-enforces the limit as a safety net. |
| `SupportsPushDownFilters` | `EqualTo`, `LessThan`, `LessThanOrEqual`, `GreaterThan`, `GreaterThanOrEqual` on top-level `StringType`, `IntegerType`, and `LongType` columns. All other predicates are returned to Spark for post-scan evaluation. |
| `SupportsPushDownAggregates` | Global COUNT(\*), COUNT(col), SUM, MIN, MAX with no GROUP BY. Aggregate pushdown is **declined when any filters are also pushed** (the native aggregate path scans all records without applying filters). Each partition emits one partial-aggregate row; Spark performs the final merge. `supportCompletePushDown` returns `false`. |

---

## Reader Options

All option names support both snake_case (canonical) and camelCase (legacy, deprecated). The canonical snake_case form is preferred.

| Option | Default | Description |
|---|---|---|
| `mode` | `FAILFAST` | Parse error mode: `FAILFAST`, `PERMISSIVE`, or `DROPMALFORMED`. |
| `blank_as_null` | `true` | Treat whitespace-only fields as null. |
| `zero_numerics_as_null` | `false` | Treat any numeric field whose parsed value is exactly 0 as null. |
| `encoding` | `UTF-8` | Character encoding: `UTF-8` (or `UTF8`), `US-ASCII` (or `ASCII`), `ISO-8859-1` (or `LATIN1`). |
| `decimal_rounding_mode` | `HALF_UP` | Decimal rounding: `HALF_UP`, `HALF_EVEN` (Banker's rounding), or `DOWN` (truncate). |
| `pre_touch_arena` | `true` | Touch every page of the off-heap arena on init to pre-fault pages and avoid page-fault latency during parsing. |
| `null_guard` | `""` (disabled) | A global sentinel string (e.g. `"NULL"`, `"N/A"`) treated as null in every column after trimming. |
| `column_name_of_corrupt_record` | `_corrupt_record` | Schema column that receives raw malformed bytes in `PERMISSIVE` mode. |
| `record_length` | `0` | Fixed record length in bytes. `0` means newline-delimited. |
| `line_delimiter` | `\n` | Record delimiter byte (single UTF-8 character). |
| `skip_header_lines` | `0` | Leading lines to treat as header records. |
| `skip_trailer_lines` | `0` | Trailing lines to treat as trailer records. |
| `header_indicator` | `H` | First byte identifying a header-type record (multi-record-type files). |
| `trailer_indicator` | `T` | First byte identifying a trailer-type record. |
| `data_indicator` | `D` | First byte identifying a data record. |
| `record_type_column` | `record_type` | Schema column used to route header/trailer/data records. |
| `rb1_size` | `1048576` (1 MB) | Ring Buffer 1 size in bytes. Increase to 2–8 MB when I/O is faster than decompression. |
| `rb2_slots` | `1024` | Legacy slot parameter (passed to native but not used as a second ring buffer). |
| `io_buffer_size` | `4194304` (4 MB) | JVM-side Hadoop read buffer size in bytes. |

### Pipeline tuning using Spark UI metrics

Nine custom metrics are exposed per partition in the Spark UI:

| Metric | High value indicates |
|---|---|
| `rb1_full_stalls_count` / `rb1_full_stalls_time_ms` | Odin cannot consume compressed data fast enough; increase `rb1_size` or simplify the schema. |
| `rb2_empty_stalls_count` / `rb2_empty_stalls_time_ms` | Hadoop I/O is the bottleneck; increase `io_buffer_size` or `rb1_size`. |
| `rb2_full_stalls_count` / `rb2_full_stalls_time_ms` | Legacy metric; currently always 0. |

For best CPU utilization, set `spark.task.cpus = 2` so the Scala I/O daemon and the Spark task thread do not compete for a single core.

---

## Null Handling

Three independent null mechanisms can be combined:

1. **Blank-as-null** (`blank_as_null = true`, default) — A field that is entirely whitespace after positional slicing is treated as null. This is the primary mechanism for space-padded fixed-width files.
2. **Null guard sentinel** (`null_guard`) — A specific string that, when matched exactly after trimming, marks any field null. Applied globally to all columns; per-column sentinels are not supported.
3. **Zero-as-null** (`zero_numerics_as_null = false`, default) — When enabled, any numeric field whose parsed value is `0` is treated as null.

---

## Parse Modes

| Mode | Behaviour on malformed record |
|---|---|
| `FAILFAST` (default) | Engine sets `error_flagged = true`. `fixate_next_rows` returns `-1`. `FixatePartitionReader.next()` throws `SparkException`. |
| `PERMISSIVE` | Failed fields are set to null. If `column_name_of_corrupt_record` exists in the schema, the raw record bytes are written to it as a UTF-8 string. |
| `DROPMALFORMED` | Malformed records are silently discarded and never emitted. |

A record is considered malformed if:
- In fixed-length mode (`record_length > 0`): the record byte count does not equal `record_length`.
- A field fails a bounds check (parsed integer outside the target type's range).
- A decimal parse fails entirely.

---

## Build Instructions

### Prerequisites

- **Odin compiler** (LLVM-based, latest stable)
- **CMake** (to build zlib-ng)
- **Java 21** (OpenJDK 21; `--enable-preview` is required)
- **Maven 3.x**
- Optional cross-compile toolchains:
  - `aarch64-linux-gnu-gcc` for Linux ARM64
  - `x86_64-w64-mingw32-gcc` for Windows x64
  - `x86_64-apple-darwin-clang` / `aarch64-apple-darwin-clang` for macOS

### Step-by-step

```bash
# 1. Build native library for the host platform.
#    Cross-compiles other targets if their toolchains are present.
#    Copies all artifacts under fixate-spark/src/main/resources/natives/<platform>/
make build-native

# 2. Compile the Scala connector (requires step 1)
make build-scala

# 3. Both together
make build

# Debug build (bounds checking enabled, no optimizations)
make -C fixate-core libfixate_core.so DEBUG=1

# Clean everything
make clean
```

### Native library placement inside the JAR

| Platform | Resource path |
|---|---|
| Linux x86_64 | `natives/linux_x64/libfixate_core.so` |
| Linux ARM64 | `natives/linux_arm64/libfixate_core.so` |
| macOS x86_64 | `natives/osx_x64/libfixate_core.dylib` |
| macOS ARM64 | `natives/osx_arm64/libfixate_core.dylib` |
| Windows x64 | `natives/windows_x64/fixate_core.dll` |

### Required JVM flags at runtime

The Panama FFI and Spark internals require these flags (already set in the Makefile `MAVEN_OPTS` for test and benchmark targets):

```
--enable-preview
--enable-native-access=ALL-UNNAMED
--add-opens=java.base/java.lang=ALL-UNNAMED
--add-opens=java.base/java.lang.invoke=ALL-UNNAMED
--add-opens=java.base/java.lang.reflect=ALL-UNNAMED
--add-opens=java.base/java.io=ALL-UNNAMED
--add-opens=java.base/java.net=ALL-UNNAMED
--add-opens=java.base/java.nio=ALL-UNNAMED
--add-opens=java.base/java.util=ALL-UNNAMED
--add-opens=java.base/java.util.concurrent=ALL-UNNAMED
--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED
--add-opens=java.base/sun.nio.ch=ALL-UNNAMED
--add-opens=java.base/sun.nio.cs=ALL-UNNAMED
--add-opens=java.base/sun.security.action=ALL-UNNAMED
--add-opens=java.base/java.security=ALL-UNNAMED
```

---

## Testing

```bash
# Native Odin unit tests (SIMD scanner, ring buffer, decimal serialization)
make test-native

# Spark integration tests
make test-scala

# Both
make test
```

---

## Performance Benchmark

The benchmark compares Fixate against a naive JVM baseline that reads each file as plain text and parses columns using `substring` + `trim` + `.toInt` / `.toBigDecimal`.

```bash
# 0.5 GB per file, 5 files, nested layout, with baseline comparison
make benchmark BENCHMARK_SIZE=0.5 BENCHMARK_FILES=5 BENCHMARK_BASELINE=true
```

### Benchmark system properties

| Property | Default | Description |
|---|---|---|
| `benchmark.size.gb` | `0.5` | Target uncompressed size per file in GB. |
| `benchmark.num.files` | `5` | Number of benchmark files to generate / read. |
| `benchmark.run.baseline` | `true` | Whether to run the naive substring baseline. |
| `benchmark.layout` | `nested` | Record shape: `flat` (110 scalar columns, record length 1151) or `nested` (110 scalar + 30 struct/array columns, record length 1391). |
| `benchmark.phases` | `1,2,3,4,5,6` | Comma-separated list of phases to run. |

### Benchmark phases

| Phase | Description |
|---|---|
| 1 | Full schema scan — all columns parsed. |
| 2 | Column-pruned scan — 11 columns selected. |
| 3 | `LIMIT 100000` query. |
| 4 | Predicate pushdown — `str_1 = 'str_val'`. |
| 5 | `COUNT(*)` aggregate — no columns parsed, pure row-iteration cost. |
| 6 | `SUM` aggregate over 7 numeric columns (`int_1`, `int_2`, `int_3`, `long_1`, `long_2`, `dec_1`, `dec_2`). |

Benchmark data files are stored under `benchmark_data/<layout>/benchmark_N.gz` and regenerated only when missing.

---

## Known Limitations

- **`DateType` and `TimestampType` are not supported.** The native engine has numeric type codes for both, but `FixateSchemaCompiler.compileDataType` does not handle them and throws `UnsupportedOperationException`. Use `StringType` and perform conversion downstream.
- **Null sentinel is global, not per-column.** The `null_guard` option applies the same sentinel string to every column. Per-column null sentinels are not supported.
- **Filter pushdown is limited to top-level scalar columns.** Filters on nested `StructType` or `ArrayType` columns, or on `DecimalType`, `BooleanType`, or float/double columns, are not pushed to the native engine and are evaluated by Spark.
- **Aggregate pushdown is declined when filters are also pushed.** The native aggregate path scans all records without applying row-level filters, so the two pushdowns are mutually exclusive.
- **No schema inference.** A schema must be supplied via `.schema(...)`.
- **One partition per file.** Each matched file maps to exactly one `InputPartition`. There is no intra-file splitting.
- **Fixed-width `ArrayType` only.** Arrays are read as a fixed-count slice of the record. Variable-length or delimited arrays are not supported.
