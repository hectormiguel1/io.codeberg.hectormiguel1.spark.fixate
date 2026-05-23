# Fixate Spark: High-Performance Off-Heap Fixed-Width & Delimited Reader

Fixate is a hyper-optimized Apache Spark DataSource V2 connector for reading fixed-width (and newline-delimited) files. It bypasses JVM heap overhead and GC latency by executing file decompression and record parsing entirely inside a native **Odin** shared library. Parsed records are serialized directly into Spark's binary **UnsafeRow** format in off-heap memory, then handed to Spark via Java **Project Panama** (Foreign Function & Memory API) with zero copy.

---

## Table of Contents

1. [Architecture Overview](#architecture-overview)
2. [Project Structure](#project-structure)
3. [Supported Spark Types](#supported-spark-types)
4. [Schema Definition & Column Mapping](#schema-definition--column-mapping)
5. [Query Pushdowns](#query-pushdowns)
6. [Reader Options](#reader-options)
7. [Null Handling](#null-handling)
8. [Parse Modes](#parse-modes)
9. [Build Instructions](#build-instructions)
10. [Testing](#testing)
11. [Performance Benchmark](#performance-benchmark)
12. [Known Limitations](#known-limitations)

---

## Architecture Overview

Fixate achieves near-bare-metal throughput through a 3-stage concurrent pipeline backed by a single off-heap memory arena:

```
Hadoop FS / Local File
        |
        | (compressed bytes)
        v
[Thread 1: Scala Background Reader]
        |  pushes raw bytes via Ring Buffer 1
        v
[Native Odin Engine — same thread, cooperative loop]
        |  decompresses (zlib-ng, gzip auto-detect)
        |  scans delimiters (SIMD AVX2/SSE2 dispatch)
        |  parses fields & serializes UnsafeRows
        v
[Spark Task Thread]
        |  calls fixate_next_rows (trivial Panama downcall)
        |  receives batch of UnsafeRow pointers
        v
Catalyst Execution Engine
```

### Key design decisions

- **Single off-heap arena**: The entire memory footprint for one partition reader — ring buffers, row pool, decompressor scratch space, blueprint copies, filter tables — is allocated in one Java Panama `Arena`. No native `malloc`/`free` calls occur during parsing.
- **Batch pull API**: Spark calls `fixate_next_rows(engine, maxBatch, ptrArray, sizeArray)` and receives up to `MAX_BATCH_SIZE` (2048) row pointers per downcall. The downcall is annotated `isTrivial()` (no GC safepoint), keeping the hot path free of JVM stop-the-world overhead.
- **SIMD delimiter scanning**: The Odin engine selects AVX2 (32-byte) or SSE2 (16-byte) vector search at runtime based on CPU feature flags, falling back to scalar for the tail bytes.
- **Zero-trim numeric parsing**: Integer parsers skip leading spaces and accumulate digits in a single pass. Trimming is only performed as a fallback when the digit sweep encounters a non-numeric character.
- **zlib-ng gzip decompression**: Statically linked into `libfixate_core.so`. Initialized with `windowBits = 47` (= `15 + 32`) for automatic GZIP/zlib header detection.

---

## Project Structure

```
fixate-spark/                         (repo root)
├── fixate-core/                      # Native Odin shared library
│   ├── src/
│   │   ├── main.odin                 # C-ABI FFI exports
│   │   ├── engine/engine.odin        # EngineInstance, EngineConfig, parse modes
│   │   ├── blueprint/blueprint.odin  # FieldDefinition schema tree, ParseSchedule
│   │   ├── parser/record_parser.odin # Record demarcation, parse loop
│   │   ├── parser/io_thread.odin     # Ring Buffer 1 consumer, decompression loop
│   │   ├── writer/field_parsers.odin # Recursive per-type field parsers
│   │   ├── writer/field_parsers_flat.odin # Flat-schedule optimised parsers
│   │   ├── writer/row_builders.odin  # UnsafeRow/UnsafeArray serialization
│   │   ├── writer/unsafe_row.odin    # UnsafeRow layout writer primitives
│   │   ├── writer/integer_parser.odin# Zero-trim int/long fast parsers
│   │   ├── decimal/decimal_parser.odin# Decimal & BigInteger serialization
│   │   ├── search/char_search.odin   # SIMD AVX2/SSE2 delimiter scanner
│   │   ├── ring_buffer/ring_buffer.odin # Ring buffer control structs
│   │   ├── zlib/zlib_decompress.odin # zlib-ng wrapper
│   │   ├── aggregate/aggregate.odin  # Aggregate pushdown accumulators
│   │   └── generator/generator.odin  # Benchmark data generator
│   └── Makefile
│
├── fixate-spark/                     # Scala Spark DataSource V2
│   └── src/main/scala/.../fixate/
│       ├── FixateDataSource.scala    # TableProvider entry point
│       ├── FixateTable.scala         # Table / ScanBuilder factory
│       ├── FixateScanBuilder.scala   # Column pruning, limit & filter pushdown
│       ├── FixateScan.scala          # Scan / custom metrics declaration
│       ├── FixateBatch.scala         # Partition planning (one file = one partition)
│       ├── FixateInputPartition.scala
│       ├── FixatePartitionReaderFactory.scala
│       ├── FixatePartitionReader.scala  # Hot-path row consumer, engine lifecycle
│       ├── FixateBackgroundReader.scala # Thread 1 Hadoop I/O daemon
│       ├── compiler/
│       │   ├── FixateSchemaCompiler.scala  # Spark DataType -> FieldDefinition
│       │   └── FixateFilterCompiler.scala  # Spark Filter -> FilterDefinition
│       ├── config/
│       │   ├── FixateReaderConfig.scala    # Parsed option bean
│       │   ├── FixateOptionHelper.scala    # Canonical + legacy key resolution
│       │   └── FixateConstants.scala       # MAX_BATCH_SIZE = 2048
│       └── jni/
│           ├── NativeLibLoader.scala   # Panama downcall handles, lib extraction
│           ├── Layouts.scala           # Panama struct layouts
│           └── FixateFieldType.scala   # Field type code constants
│
├── benchmark_data/                   # Pre-generated benchmark files
│   ├── flat/benchmark_{1..5}.gz
│   └── nested/benchmark_{1..5}.gz
├── Makefile                          # Top-level build / test / benchmark targets
└── README.md
```

---

## Supported Spark Types

`FixateSchemaCompiler` translates each Spark `DataType` into a native `FieldDefinition`. Any type not listed below throws `UnsupportedOperationException` at scan-initialization time.

| Spark Type | Native Type Code | Notes |
|---|---|---|
| `StringType` | 0 | UTF-8, ASCII, or Latin-1 (see `encoding` option) |
| `IntegerType` | 1 | Fixed-width decimal text |
| `LongType` | 2 | Fixed-width decimal text |
| `StructType` | 3 | Nested, recursively compiled |
| `ArrayType` | 4 | Fixed-element-count; `array_count` metadata required |
| `DecimalType(p,s)` | 5 | Precision ≤ 18: inline long; precision > 18: BigInteger bytes |
| `BooleanType` | 6 | See boolean parsing rules below |
| `DoubleType` | 7 | Parsed via `strconv.parse_f64` |
| `FloatType` | 8 | Parsed via `strconv.parse_f64`, cast to f32 |
| `ShortType` | 9 | Bounds-checked integer |
| `ByteType` | 10 | Bounds-checked integer |
| `DateType` | 11 | Stored as `i32` epoch-day; caller must supply a pre-formatted integer value |
| `TimestampType` | 12 | Stored as `i64` epoch-microseconds; caller must supply a pre-formatted integer value |

**Important:** `DateType` and `TimestampType` are wired in the native engine (parsed as integer epoch values) but are **not wired in `FixateSchemaCompiler`**. If you include a `DateType` or `TimestampType` column in your schema, `FixateSchemaCompiler.compileDataType` will fall through to the `other => throw new UnsupportedOperationException(...)` branch. Use `StringType` for date/timestamp columns and perform conversion downstream.

**Boolean parsing**: A field is `true` if (after whitespace trimming):
- The field exactly matches the string configured in schema metadata key `true_value`.
- Or the trimmed value is `true` / `TRUE` (case-insensitive, 4 chars).
- Or the trimmed value is a single character `T`, `t`, `Y`, `y`, or `1`.

---

## Schema Definition & Column Mapping

Fixate **requires** an explicit schema. Schema inference (`inferSchema`) is not supported and throws `IllegalArgumentException`.

Column positions are defined via Spark `Metadata` attached to each field, or via `col.<name>.length` reader options.

### Metadata keys per field

| Key | Type | Description |
|---|---|---|
| `offset` | `Long` | Byte offset of this field within the record. If omitted, offset is inferred as the cumulative sum of preceding field lengths. |
| `length` | `Long` | Byte length of this field in the record. Required for all leaf fields (or set via `col.<name>.length` option). |
| `array_count` | `Long` | Number of elements in an `ArrayType` field. Required for arrays. |
| `element_length` | `Long` | Byte length of each array element. Required for arrays. |
| `true_value` | `String` | Custom string that evaluates to `true` for `BooleanType` fields. |

### Example schema

```scala
import org.apache.spark.sql.types._

val schema = new StructType()
  .add("id",     LongType,    nullable = true,
       new MetadataBuilder().putLong("offset", 0).putLong("length", 10).build())
  .add("name",   StringType,  nullable = true,
       new MetadataBuilder().putLong("offset", 10).putLong("length", 30).build())
  .add("amount", DecimalType(15, 4), nullable = true,
       new MetadataBuilder().putLong("offset", 40).putLong("length", 15).build())

spark.read
  .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
  .schema(schema)
  .option("record_length", "55")
  .load("/data/input/*.gz")
```

### Using options instead of metadata

Field lengths can be supplied via reader options when modifying the schema is inconvenient:

```scala
spark.read
  .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
  .schema(schema)
  .option("col.id.length", "10")
  .option("col.name.length", "30")
  .load(path)
```

If both metadata and the `col.<name>.length` option are present, metadata takes precedence.

---

## Query Pushdowns

`FixateScanBuilder` implements the following DSv2 pushdown interfaces:

| Interface | Effect |
|---|---|
| `SupportsPushDownRequiredColumns` | Only columns referenced by the query are compiled into the blueprint and parsed. Unreferenced columns are skipped at parse time. |
| `SupportsPushDownLimit` | The `LIMIT n` value is passed to the native engine. The engine stops emitting rows after `n` records. `pushLimit` returns `false`, so Spark enforces the limit again as a safety net. |
| `SupportsPushDownFilters` | Simple comparison predicates on top-level `StringType`, `IntegerType`, and `LongType` columns are pushed to the native engine. Supported operators: `EqualTo`, `LessThan`, `LessThanOrEqual`, `GreaterThan`, `GreaterThanOrEqual`. Unsupported filters are returned to Spark for post-scan evaluation. |

Aggregate pushdown (`fixate_set_aggregates`) exists in the native engine but is not yet wired in `FixateScanBuilder`. Aggregates are evaluated by Spark after the scan.

---

## Reader Options

All option names support both snake_case (canonical) and camelCase (legacy, deprecated) variants. The canonical form is preferred.

| Option | Default | Description |
|---|---|---|
| `mode` | `FAILFAST` | Parse error handling mode: `FAILFAST`, `PERMISSIVE`, or `DROPMALFORMED`. |
| `blank_as_null` | `true` | Treat whitespace-only fields as null. |
| `zero_numerics_as_null` | `false` | Treat numeric fields whose parsed value is exactly 0 as null. |
| `encoding` | `UTF-8` | Character encoding: `UTF-8` (or `UTF8`), `US-ASCII` (or `ASCII`), `ISO-8859-1` (or `LATIN1`). |
| `decimal_rounding_mode` | `HALF_UP` | Decimal rounding: `HALF_UP`, `HALF_EVEN` (Banker's rounding), or `DOWN` (truncate). |
| `pre_touch_arena` | `true` | Touch every page of the off-heap arena on initialization to pre-fault pages and avoid page-fault latency during parsing. |
| `null_guard` | `""` (disabled) | A sentinel string that, when found in a field (after trimming), is treated as null. Applied globally to all columns. |
| `column_name_of_corrupt_record` | `_corrupt_record` | Name of the column that receives raw malformed record bytes in `PERMISSIVE` mode. |
| `record_length` | `0` | Fixed record length in bytes. If `0`, records are delimited by `line_delimiter`. |
| `line_delimiter` | `\n` | Record delimiter byte (single UTF-8 character). |
| `skip_header_lines` | `0` | Number of leading lines to treat as header records. |
| `skip_trailer_lines` | `0` | Number of trailing lines to treat as trailer records. |
| `header_indicator` | `H` | First character identifying a header-type record (for multi-record-type files). |
| `trailer_indicator` | `T` | First character identifying a trailer-type record. |
| `data_indicator` | `D` | First character identifying a data record. |
| `record_type_column` | `record_type` | Schema column name used to route header/trailer/data records. |
| `rb1_size` | `1048576` (1 MB) | Size in bytes of Ring Buffer 1 (compressed input). Increase to 2–8 MB when I/O throughput exceeds decompression throughput. |
| `rb2_slots` | `1024` | Slot capacity of Ring Buffer 2 (parsed output). Increase to 4096–8192 to absorb GC pauses. |
| `io_buffer_size` | `4194304` (4 MB) | JVM-side Hadoop read buffer size in bytes. |

### Pipeline tuning guidance

Three custom metrics are exposed in the Spark UI (and aggregated on the driver) to diagnose bottlenecks:

| Metric | Bottleneck indicated |
|---|---|
| High `rb1_full_stalls_count` | The Odin parser cannot keep up with Scala I/O; increase `rb1_size` or simplify the schema. |
| High `rb2_full_stalls_count` | Spark cannot consume rows fast enough; increase `rb2_slots` or tune downstream operations. |
| High `rb2_empty_stalls_count` | Hadoop I/O is the bottleneck; increase `io_buffer_size` or `rb1_size`. |

For best CPU utilization, configure `spark.task.cpus = 2` (at minimum) so the Scala I/O daemon and the Spark task thread do not share a single core.

---

## Null Handling

Three independent null mechanisms can be combined:

1. **Blank-as-null** (`blank_as_null = true`, default): A field that is entirely whitespace characters after the positional slice is treated as null. This is the primary null mechanism for space-padded fixed-width files.
2. **Null guard sentinel** (`null_guard`): A specific string (e.g. `"NULL"`, `"N/A"`) that, when matched exactly (after trimming), marks the field null. This sentinel is applied globally to all columns; per-column sentinels are not supported.
3. **Zero-as-null** (`zero_numerics_as_null = false`, default): When enabled, any numeric field whose parsed value is `0` (integer, long, decimal, float, or double) is treated as null.

---

## Parse Modes

| Mode | Behaviour on malformed record |
|---|---|
| `FAILFAST` (default) | The engine sets an error flag and stops immediately. `fixate_next_rows` returns `-1`. `FixatePartitionReader.next()` throws `SparkException`. |
| `PERMISSIVE` | Fields that fail to parse are set to null. If a `column_name_of_corrupt_record` column exists in the schema, the raw record bytes are written to it as a UTF-8 string. |
| `DROPMALFORMED` | Malformed records are silently discarded and never emitted to Spark. |

A record is "malformed" if any of the following apply:
- In fixed-length mode (`record_length > 0`): the record byte count does not equal `record_length`.
- A field fails bounds check (parsed integer outside the target type's range).
- A decimal parse fails entirely.

---

## Build Instructions

### Prerequisites

- **Odin compiler** (LLVM-based; latest stable recommended)
- **CMake** (for building zlib-ng)
- **Java 21** (OpenJDK 21 required; `--enable-preview` is used)
- **Maven 3.x**
- Optional cross-compile toolchains:
  - `aarch64-linux-gnu-gcc` for Linux ARM64
  - `x86_64-w64-mingw32-gcc` for Windows x64
  - `x86_64-apple-darwin-clang` / `aarch64-apple-darwin-clang` for macOS

### Build the native library and copy it into Spark resources

```bash
# Builds libfixate_core.so for the host platform, cross-compiles other targets
# if their toolchains are present, and copies all artifacts under
# fixate-spark/src/main/resources/natives/<platform>/
make build-native
```

The resulting platform layout inside the JAR:

| Platform | Path |
|---|---|
| Linux x86_64 | `natives/linux_x64/libfixate_core.so` |
| Linux ARM64 | `natives/linux_arm64/libfixate_core.so` |
| macOS x86_64 | `natives/osx_x64/libfixate_core.dylib` |
| macOS ARM64 | `natives/osx_arm64/libfixate_core.dylib` |
| Windows x64 | `natives/windows_x64/fixate_core.dll` |

### Compile the Scala connector

```bash
# Requires build-native to have run first
make build-scala
```

### Full build

```bash
make build
```

### Clean

```bash
make clean
```

### Debug build (bounds checking enabled, no optimizations)

```bash
make -C fixate-core libfixate_core.so DEBUG=1
```

### JVM flags required at runtime

The Panama FFI and Spark internals require the following JVM flags (already included in the Makefile `MAVEN_OPTS` for tests and benchmarks):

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

### Native unit tests

Runs the Odin test suite (SIMD scanner, ring buffer math, decimal serialization):

```bash
make test-native
```

### Spark integration tests

```bash
make test-scala
```

---

## Performance Benchmark

The benchmark compares Fixate against a naive JVM baseline that reads each file as a raw text file and parses columns with `substring` + `trim` + `.toInt` / `toBigDecimal`.

### Generate benchmark data and run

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
| `benchmark.layout` | `nested` | Record shape: `flat` (110 scalar columns) or `nested` (110 scalar + 30 struct/array columns). |
| `benchmark.phases` | `1,2,3,4,5,6` | Comma-separated list of phases to run. |

### Benchmark phases

| Phase | Description |
|---|---|
| 1 | Full schema scan (all columns). |
| 2 | Column-pruned scan (11 columns selected). |
| 3 | `LIMIT 100000` query. |
| 4 | Predicate pushdown (`str_1 = 'str_val'`). |
| 5 | `COUNT(*)` aggregate (no columns parsed). |
| 6 | `SUM` aggregate over 7 numeric columns. |

Benchmark data files are stored under `benchmark_data/<layout>/benchmark_N.gz` and are re-generated only if missing.

---

## Known Limitations

- **`DateType` and `TimestampType` are not supported in `FixateSchemaCompiler`**. The native engine has numeric type codes for both (codes 11 and 12), and the parsers store them as `i32` epoch-day and `i64` epoch-microseconds respectively. However, `FixateSchemaCompiler.compileDataType` does not handle these cases and throws `UnsupportedOperationException`. Use `StringType` for date/timestamp columns.

- **Null sentinel is global, not per-column**. The `null_guard` option applies the same sentinel string to every column in the schema. There is no mechanism to configure different null sentinels per column.

- **Filter pushdown is limited to top-level scalar columns**. Filters on nested `StructType` or `ArrayType` columns, or on `DecimalType`, `BooleanType`, `DoubleType`, etc., are not pushed to the native engine and are evaluated by Spark.

- **Aggregate pushdown is not yet wired**. `fixate_set_aggregates` is implemented in the native engine, but `FixateScanBuilder` does not implement `SupportsPushDownAggregates`. All aggregates are executed by Spark after the scan.

- **No schema inference**. `FixateDataSource.inferSchema` always throws `IllegalArgumentException`. A schema must be supplied via `.schema(...)`.

- **One partition per file**. `FixateBatch.planInputPartitions` maps each matched file to exactly one `InputPartition`. There is no intra-file splitting.

- **Fixed-width `ArrayType` only**. Arrays are read as a fixed-count slice of the record. Variable-length or delimited arrays are not supported.
