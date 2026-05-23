# Fixate: Component Architecture & Technical Reference

This document is a developer-grade reference for every component in Fixate, covering both the Scala Spark connector (`fixate-spark`) and the native Odin engine (`fixate-core`).

---

## 1. Scala DSv2 Connector (`fixate-spark`)

### 1.1 Class Hierarchy

```mermaid
%%{init: {'theme':'dark'}}%%
classDiagram
    direction TB

    class FixateDataSource:::green {
        TableProvider
        +inferSchema() throws IllegalArgumentException
        +getTable(schema, transforms, props) Table
        +supportsExternalMetadata() true
    }
    class FixateTable:::green {
        Table + SupportsRead
        +schema StructType
        +capabilities() BATCH_READ
        +newScanBuilder(options) ScanBuilder
    }
    class FixateScanBuilder:::green {
        SupportsPushDownRequiredColumns
        SupportsPushDownLimit
        SupportsPushDownFilters
        SupportsPushDownAggregates
        +pruneColumns(requiredSchema)
        +pushLimit(n) Boolean
        +pushFilters(filters) Array~Filter~
        +pushAggregation(agg) Boolean
        +supportCompletePushDown() false
        +build() Scan
    }
    class FixateScan:::green {
        Scan
        +readSchema() pruned or agg partial schema
        +toBatch() Batch
        +description() String
        +supportedCustomMetrics() Array~CustomMetric~
    }
    class FixateBatch:::green {
        Batch
        +planInputPartitions() Array~InputPartition~
        +createReaderFactory() PartitionReaderFactory
    }
    class FixateInputPartition:::green {
        InputPartition
        path String
        fileIndex Int
        fileSize Long
    }
    class FixatePartitionReaderFactory:::green {
        PartitionReaderFactory
        +createReader(partition) PartitionReader~InternalRow~
    }
    class FixatePartitionReader:::green {
        PartitionReader~InternalRow~
        +next() Boolean
        +get() InternalRow
        +close()
        +currentMetricsValues() Array~CustomTaskMetric~
    }
    class FixateBackgroundReader:::green {
        Thread daemon
        +start()
        +stop()
        +getAndResetBytesRead() Long
    }

    FixateDataSource --> FixateTable
    FixateTable --> FixateScanBuilder
    FixateScanBuilder --> FixateScan
    FixateScan --> FixateBatch
    FixateBatch --> FixateInputPartition
    FixateBatch --> FixatePartitionReaderFactory
    FixatePartitionReaderFactory --> FixatePartitionReader
    FixatePartitionReader --> FixateBackgroundReader

    classDef green fill:#243a21,stroke:#4e9a43,color:#e6e6e6
```

### 1.2 FixateDataSource

Entry point registered via Spark's DataSource V2 service-loader mechanism (format name `io.codeberg.hectormiguel.spark.fixate.FixateDataSource`). Does not support schema inference; `inferSchema` always throws `IllegalArgumentException` to force callers to supply `.schema(...)`.

### 1.3 FixateScanBuilder

Implements all four pushdown interfaces. Key decisions:

- **Column pruning**: the pruned schema is stored and later forwarded to both the schema compiler and the native engine. Only pruned columns are compiled into the blueprint.
- **Limit**: `pushLimit` stores the value and returns `false` so Spark re-enforces the limit as a safety net.
- **Filters**: `isFilterSupported` accepts comparisons (`EqualTo`, `LessThan`, `LessThanOrEqual`, `GreaterThan`, `GreaterThanOrEqual`) on top-level `StringType`, `IntegerType`, and `LongType` columns only. All other filter shapes are returned unsupported to Spark.
- **Aggregates**: delegates to `FixateAggregateCompiler.compile`. Immediately declines (returns `false`) when any filters are already pushed, because the native aggregate accumulator path processes all records without filter evaluation.

### 1.4 FixateBatch

Resolves the `path` option using Hadoop `FileSystem.globStatus` / `listStatus`. Each matched file becomes one `FixateInputPartition`. Throws `FileNotFoundException` when no files match. One partition per file; no intra-file splitting.

### 1.5 FixatePartitionReader

Manages the full lifecycle of one native engine instance. Construction sequence:

1. `FixateSchemaCompiler.compileSchema` — translates Spark schema to off-heap `FieldDefinition` trees.
2. `fixate_get_required_memory_size` — computes the exact arena footprint.
3. Memory limit check against `spark.executor.memory`.
4. `Arena.allocate(size, 64)` — single Panama allocation.
5. `fixate_initialize` — sets up the entire engine inside the arena.
6. `fixate_set_aggregates` — if aggregate pushdown was accepted.
7. `FixateBackgroundReader.start()` — spawns the I/O daemon.
8. Register `TaskCompletionListener` to call `close()` on task cancellation.

`next()` loop: calls `fixate_next_rows(engine, 2048, ptrArray, sizeArray)`. On `-2` (stall), calls `fixate_wait_for_data` and retries. On `0` (EOF), returns `false`. On `-1` (error), throws `SparkException`. On success, calls `reusableRow.pointTo(null, rowAddr, rowSize)` — zero allocation per row.

`close()` is synchronized and idempotent. It stops the background reader, calls `fixate_destroy`, and closes the Panama Arena (which releases the entire off-heap footprint in one operation).

### 1.6 FixateBackgroundReader

Daemon thread. Reads from Hadoop `FSDataInputStream` using a `config.ioBufferSize`-byte JVM byte array (default 4 MB). Writes into Ring Buffer 1 with wrap-around: if the write would exceed the end of the circular buffer, it is split into two `MemorySegment.copy` calls. On Ring Buffer 1 full: records the stall start time, increments `full_stalls_count` in the off-heap header, parks for 100 microseconds, retries. Calls `fixate_notify_pushed` (semaphore post) after each write. On EOF or exception, calls `fixate_signal_eof`. Exposes `getAndResetBytesRead()` (lock-free `AtomicLong`) so the Spark task thread can update Hadoop `InputMetrics` once per batch refill.

### 1.7 FixateSchemaCompiler

Translates the Spark schema (after pruning) to off-heap `FieldDefinition` nodes in the Panama Arena. Column offsets are resolved as follows:

1. `offset` metadata on the field (highest priority).
2. Accumulated sum of preceding field lengths (auto-offset inference).

Column lengths are resolved as:

1. `length` metadata on the field.
2. `col.<fieldName>.length` reader option.
3. `0` — causes a validation error for non-struct/non-array leaf fields.

Supported types: `StringType`, `IntegerType`, `LongType`, `StructType`, `ArrayType`, `DecimalType`, `BooleanType`, `DoubleType`, `FloatType`, `ShortType`, `ByteType`. `DateType` and `TimestampType` throw `UnsupportedOperationException`.

Boolean fields read an optional `true_value` from field metadata and allocate an off-heap copy of those bytes for the native engine to compare against.

### 1.8 FixateAggregateCompiler

Translates a `Aggregation` (DSv2 aggregate expression) into a `FixateAggSpec`, or returns `None` if any part is unsupported:

- GROUP BY must be empty.
- Each aggregate must be one of: non-distinct `CountStar`, non-distinct `Count(col)`, non-distinct `Sum`, `Min`, `Max`.
- The source column must have a numeric type (Integer, Long, Decimal, Float, Double, Short, Byte).

The partial-aggregate output schema follows Spark's own rules for intermediate types (e.g., `SUM(IntegerType)` → `LongType`; `SUM(DecimalType(p,s))` → `DecimalType(min(38, p+10), s)`) so that Spark's final-merge step lines up correctly.

### 1.9 FixateFilterCompiler

Translates the pushed `sources.Filter` array into `PushedFilter` case class instances, then `FixatePartitionReader.allocateFiltersSegment` serializes them into off-heap `FilterDefinition` structs.

| Spark filter | op code | Supported column types |
|---|---|---|
| `EqualTo` | 0 | String, Int, Long |
| `LessThan` | 1 | String, Int, Long |
| `LessThanOrEqual` | 2 | String, Int, Long |
| `GreaterThan` | 3 | String, Int, Long |
| `GreaterThanOrEqual` | 4 | String, Int, Long |

### 1.10 NativeLibLoader

Singleton object. Loaded at JVM class initialization time. Performs platform detection from `os.name` and `os.arch` system properties, extracts the matching native library from the JAR to a temp file, loads it with `System.load`, and creates `MethodHandle` instances for all exported symbols via `Linker.nativeLinker().downcallHandle`. All handles are eagerly created; any missing symbol causes `UnsatisfiedLinkError` at load time rather than at the first call.

`fixate_next_rows` is annotated `Linker.Option.isTrivial()`: no GC safepoint transition on the JVM side, keeping the hot-path batch pull free of stop-the-world overhead.

### 1.11 Layouts

Panama `StructLayout` definitions that exactly mirror the Odin structs:

| Layout constant | Odin struct | Size |
|---|---|---|
| `FieldDefinitionLayout` | `FieldDefinition` | 64 bytes |
| `EngineConfigLayout` | `EngineConfig` | 64 bytes |
| `OutputRowSlotLayout` | _(output row slot)_ | 16 bytes |
| `RingBuffer1HeaderLayout` | `RingBuffer1Header` | 152 bytes (cache-line padded) |
| `RingBuffer2HeaderLayout` | _(legacy)_ | 64 bytes |
| `FilterDefinitionLayout` | `FilterDefinition` | 40 bytes |

---

## 2. Native Odin Engine (`fixate-core`)

### 2.1 C-ABI Exports (`main.odin`)

All exported procedures use `@(export)` and `proc "c"` (standard C calling convention):

```mermaid
%%{init: {'theme':'dark'}}%%
flowchart LR
    subgraph Init["Initialization"]
        gm["fixate_get_required_memory_size()"]:::orange
        init["fixate_initialize()"]:::orange
        grba["fixate_get_raw_buffer_address()"]:::orange
        sa["fixate_set_aggregates()"]:::orange
    end
    subgraph HotPath["Hot Path (per-batch)"]
        nr["fixate_next_rows() — isTrivial"]:::orange
        np["fixate_notify_pushed()"]:::orange
        wfd["fixate_wait_for_data()"]:::orange
    end
    subgraph Teardown["Teardown"]
        se["fixate_signal_eof()"]:::orange
        destr["fixate_destroy()"]:::orange
    end
    subgraph Telemetry["Telemetry"]
        gmet["fixate_get_metrics()"]:::orange
        gcc["fixate_get_column_cycles()"]:::orange
    end

    classDef orange fill:#3e2d21,stroke:#d27b19,color:#e6e6e6
```

| Export | Purpose |
|---|---|
| `fixate_get_required_memory_size` | Computes exact bytes for the arena. Call before `fixate_initialize`. |
| `fixate_initialize` | Sets up the complete engine state within the caller-allocated arena. Returns opaque engine handle. |
| `fixate_destroy` | Tears down the zlib-ng decompressor stream. Does not free the arena. |
| `fixate_get_raw_buffer_address` | Returns Ring Buffer 1 base address for Scala to map as a `MemorySegment`. |
| `fixate_notify_pushed` | Semaphore post — wakes the engine if it is waiting for data. |
| `fixate_signal_eof` | Marks input exhausted and posts the semaphore. |
| `fixate_next_rows` | Batch pull: processes the cooperative loop and returns up to `max_rows` UnsafeRow pointers. Return codes: `>0` rows ready, `0` EOF, `-1` error, `-2` stalled. |
| `fixate_wait_for_data` | Semaphore wait until Thread 1 pushes more data. |
| `fixate_wait_for_space` | Semaphore wait until Ring Buffer 1 has write capacity. |
| `fixate_get_metrics` | Reads stall counters into a `MetricsStruct`. |
| `fixate_get_column_cycles` | Reads per-column CPU cycle profiling counters. |
| `fixate_set_aggregates` | Configures aggregate mode. Must be called after `fixate_initialize` and before the first `fixate_next_rows`. |

### 2.2 EngineInstance (`engine/engine.odin`)

The central state struct. All memory pointed to by its fields lives within the same arena-backed allocator. Key fields:

| Field | Description |
|---|---|
| `allocator` / `arena` | Arena-backed allocator; no heap allocations during parsing |
| `blueprint` | Pointer to compiled `FieldDefinition` tree |
| `schedule` | Pre-built flat `ParseSchedule` for the hot path |
| `config` | Copy of `EngineConfig` passed from Scala |
| `rb1_header` | Ring Buffer 1 control header (within arena) |
| `rb1_data` | Ring Buffer 1 data bytes slice |
| `rb1_sem` / `rb1_space_sem` | Semaphores for producer/consumer synchronization |
| `local_buf` | 1 MB decompression output buffer |
| `row_buffer` | Single-row scratch buffer (`max_row_size + 64 KB`) |
| `batch_row_buffer` | 4 MB batch buffer; UnsafeRows written contiguously, 8-byte aligned |
| `dec` / `dec_initialized` | zlib-ng decompressor state |
| `fixed_bounds_safe` | When `true`, per-field bounds checks are skipped on the hot path |
| `filters` / `filter_count` | Compiled pushed filter array |
| `agg_mode` / `agg_defs` / `agg_states` | Aggregate accumulator state |
| `char_search_fn` | Function pointer to best SIMD delimiter scanner |

**Parse modes** (`ParseMode` enum):
- `FailFast = 0` (default): sets `error_flagged = true`; engine stops.
- `Permissive = 1`: failed fields → null; raw record written to corrupt column if configured.
- `DropMalformed = 2`: malformed records silently discarded.

**Encoding types** (`EncodingType` enum):
- `Utf8 = 0` (default)
- `UsAscii = 1`
- `Latin1 = 2` — activates Latin-1 → UTF-8 expansion in the string writer.

**Rounding modes** (`RoundingMode` enum):
- `HalfUp = 0` (default) — round half away from zero.
- `HalfEven = 1` — Banker's rounding; round half to even.
- `Down = 2` — truncate towards zero.

### 2.3 Blueprint & ParseSchedule (`blueprint/blueprint.odin`)

`FieldDefinition` is the recursive schema tree. Each node carries `type_code`, `offset`, `length`, and type-specific fields (`nested_fields` + `field_count` for structs; `array_element` + `array_count` for arrays; `precision` + `scale` for decimals; `true_value_ptr` + `true_value_len` for booleans).

`build_parse_schedule` flattens the tree into a sequential `ParseInstruction` slice. Each instruction contains the same fields as `FieldDefinition` plus `nested_start` and `nested_count` indices to locate child instructions within the same flat slice. The hot path iterates this flat array rather than recursing, improving branch predictability and cache locality.

`calculate_max_row_size` recursively computes the worst-case serialized UnsafeRow byte size for buffer allocation.

### 2.4 Parser Loop (`parser/`)

**`io_thread_decompress_chunk`** — drains available bytes from Ring Buffer 1 using `rb1_unread_data`, copies them into the engine's `rb1_temp_buf` handling wrap-around, then feeds them to `zlib-ng`. Decompressed bytes accumulate in `local_buf` up to `local_write_offset`.

**`io_thread_ensure_buffer_space`** — when `local_buf` is nearly full, shifts the unprocessed portion (from `local_read_offset` to `local_write_offset`) to the front.

**`parse_next_record`** — identifies the next complete record in `local_buf`:
- Delimited mode: calls `char_search_fn` to find the delimiter.
- Fixed-width mode: slices `record_length` bytes.
- Validates record length when `record_length > 0`.
- Dispatches to `write_data_row` (normal records) or header/trailer routing.

### 2.5 Field Parsers (`writer/field_parsers_flat.odin`)

`parse_field_flat` is the hot-path entry point driven by the flat `ParseSchedule`. It executes a single `#partial switch` on `inst.type_code`, then:

1. Calls `is_field_null` (blank-as-null + null guard check) after trimming.
2. For numerics: calls `parse_long_fast`, validates bounds, optionally applies `zero_numerics_as_null`.
3. For float/double: calls `strconv.parse_f64`.
4. For decimal: calls `decimal.parse_decimal_fast` with precision, scale, and rounding mode.
5. For struct: delegates to `write_nested_struct_flat`.
6. For array: delegates to `write_nested_array_flat`.

When `fixed_bounds_safe` is `true`, the per-field `start + length > len(record)` check is skipped.

### 2.6 Integer Parser (`writer/integer_parser.odin`)

`parse_int_fast` and `parse_long_fast` skip leading spaces and accumulate ASCII digit values in a single pass. They return `{0, false}` immediately on any non-digit non-space character. The caller falls back to `trim_space_bytes` only when the fast parse fails.

### 2.7 Decimal Parser (`decimal/decimal_parser.odin`)

Generic over the accumulator type via Odin's parametric procedures (`T = i64` for precision ≤ 18, `T = i128` for precision > 18). The dispatch point `parse_decimal_fast` selects the accumulator based on precision before calling `parse_decimal_generic`. A precomputed `POWERS_OF_10[39]` table avoids repeated multiplication during scale alignment. After digit accumulation, `decimal_apply_padding` multiplies the accumulator for missing fractional digits, and `decimal_apply_rounding` adjusts the last digit according to the configured mode.

`i128_to_biginteger_bytes` converts the signed `i128` result to Java `BigInteger` format: 16 bytes big-endian, leading redundant sign bytes stripped, a sign-extension byte prepended when the MSB of the trimmed slice conflicts with the actual sign.

### 2.8 UnsafeRow Serialization (`writer/unsafe_row.odin`, `writer/row_builders.odin`)

`UnsafeRowWriter` tracks a target byte slice (within `batch_row_buffer`), `null_bitset_size` (bytes for the null bitset: `ceil(field_count/64) * 8`), and `current_var_offset` (next write position in the variable-width section).

- **Primitive writers** (`row_writer_write_int`, `row_writer_write_long`, etc.) write directly into the 8-byte fixed slot at `null_bitset_size + fieldIndex * 8`.
- **Variable-length writers** (`row_writer_write_string`, `row_writer_write_decimal_large`) append data to the variable-width section and store a packed `(offset:32 | length:32)` word in the fixed slot. Each variable-width block is padded to an 8-byte boundary.
- `row_writer_write_null` sets bit `fieldIndex` in the null bitset and writes zero to the fixed slot.

`UnsafeArrayWriter` follows Spark's `UnsafeArrayData` layout: an 8-byte element count header, a null bitset, fixed element slots, and a variable-width section.

### 2.9 SIMD Delimiter Scanner (`search/char_search.odin`)

`char_search_select()` is called once at engine initialization and returns a function pointer:

- **`char_search_avx2`** (`@(enable_target_feature="avx2")`): Broadcasts delimiter into `simd.u8x32`, loads 32-byte chunks, calls `simd.lanes_eq` for equality, extracts MSB mask via `simd.extract_msbs`, finds first match position with `intrinsics.count_trailing_zeros`.
- **`char_search_simd128`**: Same with `simd.u8x16` (SSE2 on x86, NEON on ARM64).
- **`char_search_scalar`**: Byte-by-byte fallback.

Platform selection: on `amd64`, AVX2 if available, else SSE2. On `arm64`, always the 128-bit path.

### 2.10 Ring Buffer 1 (`ring_buffer/ring_buffer.odin`)

`RingBuffer1Header` uses explicit cache-line padding between `write_ptr` and `read_ptr` to prevent false sharing between Thread 1 (writer) and the Odin engine (reader). Both pointers are monotonically increasing byte counters accessed with acquire/release atomics. Modular ring index: `ptr % capacity`.

`rb1_unread_data` returns `write_ptr - read_ptr`. `rb1_space_available` returns `capacity - (write_ptr - read_ptr)`.

### 2.11 zlib-ng Wrapper (`zlib/zlib_decompress.odin`)

Wraps zlib-ng (a high-performance fork of zlib) via Odin's `foreign import` system. Statically linked into the shared library at build time.

- `decompressor_init(&dec, 47)`: `windowBits = 15 + 32 = 47` enables automatic GZIP/zlib/deflate header detection.
- `decompressor_reset`: Calls `inflateReset` to reuse the decompressor between GZIP members without reallocating internal tables.
- `decompressor_destroy`: Calls `inflateEnd`.

### 2.12 Aggregate Accumulators (`aggregate/aggregate.odin`)

`agg_update_record` is called from `parse_next_record` for each DATA record when `agg_mode` is active. It iterates the `agg_defs` array and updates the corresponding `AggState` accumulator, using the decimal parser for `Decimal` type columns and `strconv.parse_f64` for float/double columns.

`agg_emit_partial` is called exactly once at EOF. It builds a single `UnsafeRow` with the partial aggregate results: `COUNT*` and `COUNT(col)` use `row_writer_write_long` (always non-null, even for zero counts); `SUM/MIN/MAX` write null when `state.seen == false`. Decimal SUM output precision is `min(38, source_precision + 10)`. The completed row pointer is returned to Spark as the sole output of the partition.

---

## 3. Build System

### fixate-core/Makefile

| Target | Action |
|---|---|
| `all` | `libfixate_core.so` (host) + `fixate_generator` |
| `libfixate_core.so` | `odin build src -build-mode:shared -o:speed -no-bounds-check -disable-assert`, link `zlib-ng/build/libz.a` and `-lpthread` |
| `libfixate_core_arm64.so` | Cross-compile for Linux ARM64 (requires `aarch64-linux-gnu-gcc`) |
| `fixate_core.dll` | Cross-compile for Windows x64 (requires `x86_64-w64-mingw32-gcc`) |
| `libfixate_core_darwin_amd64.dylib` | Cross-compile for macOS x86_64 (requires Darwin cross-compiler) |
| `libfixate_core_darwin_arm64.dylib` | Cross-compile for macOS ARM64 (requires Darwin cross-compiler) |
| `test` | `odin test src` with zlib-ng static link |
| `clean` | Remove all built artifacts |
| `DEBUG=1` | Override to use `-o:none -debug` instead of speed flags |

The zlib-ng repository is cloned with `--depth 1` and built via CMake with `-DZLIB_COMPAT=ON -DBUILD_TESTING=OFF`. Separate CMake build directories are used for each cross-compilation target.

### Root Makefile

| Target | Action |
|---|---|
| `build` | `build-native` + `build-scala` |
| `build-native` | Builds all platform variants and copies to `fixate-spark/src/main/resources/natives/` |
| `build-scala` | `mvn compile` with Java 21 |
| `test` | `test-native` + `test-scala` |
| `test-native` | Odin test suite |
| `test-scala` | `mvn test` with Java 21 |
| `benchmark` | Runs `PerformanceBenchmark` main class with full Panama / preview JVM flags |
| `clean` | Clean both modules |

Benchmark variables: `BENCHMARK_SIZE` (default `0.5` GB), `BENCHMARK_FILES` (default `5`), `BENCHMARK_BASELINE` (default `true`).
