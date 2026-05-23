# Fixate: Component Architecture & Technical Reference

This document provides a developer-grade reference for the internal components of Fixate, covering both the native Odin engine (`fixate-core`) and the Scala Spark DataSource connector (`fixate-spark`).

---

## 1. `fixate-spark` — Scala DataSource V2 Connector

### 1.1 Class Hierarchy

```
FixateDataSource  (TableProvider)
  └─ getTable() -> FixateTable  (Table, SupportsRead)
       └─ newScanBuilder() -> FixateScanBuilder
            (SupportsPushDownRequiredColumns,
             SupportsPushDownLimit,
             SupportsPushDownFilters)
            └─ build() -> FixateScan  (Scan)
                 └─ toBatch() -> FixateBatch  (Batch)
                      ├─ planInputPartitions() -> [FixateInputPartition, ...]
                      └─ createReaderFactory() -> FixatePartitionReaderFactory
                           └─ createReader() -> FixatePartitionReader
                                               (PartitionReader[InternalRow])
```

### 1.2 `FixateDataSource`

Entry point registered in the Spark DataSource V2 service provider. Does not support schema inference (`inferSchema` throws `IllegalArgumentException`). Always requires `.schema(...)`.

### 1.3 `FixateScanBuilder`

Implements three pushdown interfaces:

- **`SupportsPushDownRequiredColumns`**: Stores the pruned schema. Only pruned columns are compiled into the native blueprint.
- **`SupportsPushDownLimit`**: Stores the limit value. `pushLimit` returns `false` (Spark re-enforces).
- **`SupportsPushDownFilters`**: Accepts `EqualTo`, `LessThan`, `LessThanOrEqual`, `GreaterThan`, `GreaterThanOrEqual` predicates on top-level `StringType`, `IntegerType`, and `LongType` columns. All other filter types are returned to Spark for post-scan evaluation.

### 1.4 `FixateBatch`

Resolves the `path` option using Hadoop `FileSystem.globStatus` / `listStatus`. Each matched file becomes one `FixateInputPartition` (no intra-file splitting). Throws `FileNotFoundException` if no files match.

### 1.5 `FixatePartitionReader`

Manages the full lifecycle of one native engine instance:

1. **Construction**: Calls `FixateSchemaCompiler.compileSchema`, allocates the Panama Arena, calls `fixate_get_required_memory_size`, validates against executor memory, calls `fixate_initialize`, starts `FixateBackgroundReader`.
2. **`next()`**: Fetches batches of up to `MAX_BATCH_SIZE` (2048) row pointers via `fixate_next_rows`. On `-2` (stall), calls `fixate_wait_for_data` and retries. Uses `reusableRow.pointTo(null, addr, size)` — zero-copy, no heap allocation per row.
3. **`get()`**: Returns the reusable `UnsafeRow` instance (already pointed at the current row).
4. **`close()`**: Stops the background reader, calls `fixate_destroy`, closes the Panama Arena. Also registered as a `TaskCompletionListener` to handle Spark task cancellation.
5. **Metrics**: `currentMetricsValues()` returns 9 `CustomTaskMetric` entries covering stall counts/times, split count, file size, and file index.

### 1.6 `FixateBackgroundReader`

Daemon thread that reads from Hadoop FS and writes to Ring Buffer 1:

- Uses a `config.ioBufferSize`-byte (`4 MB` default) JVM byte array as read buffer.
- Writes into Ring Buffer 1 using `MemorySegment.copy` with wrap-around logic for the circular buffer.
- On full Ring Buffer 1: tracks stall start time, increments `full_stalls_count` directly in off-heap header, parks for 100 microseconds, retries.
- Calls `fixate_notify_pushed` after each successful write (semaphore post to wake the engine).
- Calls `fixate_signal_eof` in the `finally` block on EOF or exception.
- Exposes `getAndResetBytesRead()` (lock-free `AtomicLong`) for Hadoop `InputMetrics` updates.

### 1.7 `FixateSchemaCompiler`

Recursively translates the pruned Spark schema into off-heap `FieldDefinition` nodes:

- Uses `buildOriginalFieldsMap` to compute `(offset, length)` pairs for all fields in the original schema, supporting auto-offset inference when `offset` metadata is absent.
- Calls `validateChildField` to enforce that every non-corrupt, non-nested leaf field has a positive length.
- For `BooleanType`: checks field metadata for `true_value` key and allocates an off-heap copy of the custom true-string bytes.

### 1.8 `FixateFilterCompiler`

Translates the pushed `sources.Filter` array into `PushedFilter` case class instances, then `FixatePartitionReader` serializes them into off-heap `FilterDefinition` structs.

Supported filter types: `EqualTo` (op=0), `LessThan` (op=1), `LessThanOrEqual` (op=2), `GreaterThan` (op=3), `GreaterThanOrEqual` (op=4).

Supported column types for filter pushdown: `StringType`, `IntegerType`, `LongType`.

### 1.9 `NativeLibLoader`

Singleton object. Loaded at class initialization time. Extracts the platform-appropriate native library from the JAR to a temp file, loads it, builds a `SymbolLookup`, and creates `MethodHandle` instances for all exported functions.

**All method handles are eagerly created** — if any symbol is missing from the library, the JVM throws `UnsatisfiedLinkError` during class loading, not during the first call.

---

## 2. `fixate-core` — Native Odin Engine

### 2.1 `main.odin` — C-ABI Exports

Provides all `@(export) proc "c"` entry points:

- `fixate_get_required_memory_size`: Computes the exact byte count for the arena allocation.
- `fixate_initialize`: Sets up the entire engine state within the pre-allocated arena.
- `fixate_destroy`: Tears down the zlib-ng decompressor stream.
- `fixate_get_raw_buffer_address`: Returns Ring Buffer 1 address for Scala to write into.
- `fixate_notify_pushed`: Semaphore post to wake the engine's cooperative loop.
- `fixate_signal_eof`: Marks EOF and wakes the loop.
- `fixate_next_rows`: Batch pull — processes the cooperative parse loop and returns up to `max_rows` row pointers.
- `fixate_next_row`: Single-row pull (legacy, also used in tests).
- `fixate_wait_for_data`: Semaphore wait until data is available.
- `fixate_wait_for_space`: Semaphore wait until Ring Buffer 1 has write capacity.
- `fixate_get_metrics`: Reads telemetry counters.
- `fixate_get_column_cycles`: Reads per-column CPU cycle profiling data.
- `fixate_set_aggregates`: Configures aggregate accumulation mode.

### 2.2 `engine/engine.odin` — EngineInstance

The central state struct for one partition read. Key fields:

| Field | Description |
|---|---|
| `allocator` / `arena` | Arena-backed allocator; all allocations within the engine go here |
| `blueprint` | Pointer to the compiled `FieldDefinition` tree |
| `schedule` | Pre-built flat `ParseSchedule` for the hot path |
| `config` | Copy of `EngineConfig` passed from Scala |
| `rb1_header` | Pointer to Ring Buffer 1 control header (within arena) |
| `rb1_data` | Slice of Ring Buffer 1 data bytes |
| `rb1_sem` / `rb1_space_sem` | Semaphores for producer/consumer synchronization |
| `local_buf` | 1 MB thread-local decompression output buffer |
| `row_buffer` | Single-row scratch buffer (max_row_size + 64 KB) |
| `batch_row_buffer` | 4 MB batch buffer; rows written contiguously, 8-byte aligned |
| `dec` / `dec_initialized` | zlib-ng decompressor state |
| `fixed_bounds_safe` | When `true`, per-field bounds checks are skipped on the hot path |
| `filters` / `filter_count` | Pushed filters |
| `agg_mode` / `agg_defs` / `agg_states` | Aggregate mode state |

**Parse modes** (`ParseMode` enum):
- `FailFast = 0` (default): Engine halts and sets `error_flagged = true`.
- `Permissive = 1`: Failed fields are null; raw record written to corrupt column if configured.
- `DropMalformed = 2`: Malformed records are silently discarded.

**Encoding types** (`EncodingType` enum):
- `Utf8 = 0` (default)
- `UsAscii = 1`
- `Latin1 = 2` — activates Latin-1 to UTF-8 translation in the string writer.

**Decimal rounding modes** (`RoundingMode` enum):
- `HalfUp = 0` (default)
- `HalfEven = 1` (Banker's rounding)
- `Down = 2` (truncate)

### 2.3 `blueprint/blueprint.odin` — Schema Representation

Defines `FieldDefinition` and `ParseInstruction` types. Key procedures:

- `build_parse_schedule`: Flattens the recursive `FieldDefinition` tree into a sequential `ParseInstruction` slice. Nested structs and arrays are encoded with `nested_start` and `nested_count` indices into the same flat slice.
- `calculate_max_row_size`: Recursively computes the worst-case serialized `UnsafeRow` byte size for buffer allocation.

### 2.4 `parser/record_parser.odin` & `parser/io_thread.odin` — Parse Loop

- `io_thread_decompress_chunk`: Drains available bytes from Ring Buffer 1, decompresses into `local_buf` via zlib-ng, and appends to the engine's local write offset.
- `io_thread_ensure_buffer_space`: Shifts unprocessed bytes to the front of `local_buf` when it becomes full.
- `parse_next_record`: Identifies the next complete record in `local_buf`:
  - In delimited mode: searches for `delimiter` using `char_search_fn`.
  - In fixed-width mode: slices exactly `record_length` bytes.
  - Validates record length against `record_length` (if > 0).
  - Dispatches to field writers.

### 2.5 `writer/field_parsers_flat.odin` — Hot-Path Field Parsing

`parse_field_flat` is the hot-path entry point, driven by the flat `ParseSchedule`:

- Performs a single `#partial switch` on `inst.type_code`.
- Calls `is_field_null` (blank-as-null + null guard check) after trimming.
- For numerics: calls `parse_long_fast`, validates bounds, checks `zero_numerics_as_null`.
- For float/double: calls `strconv.parse_f64`.
- For decimal: calls `decimal.parse_decimal_fast` with precision, scale, and rounding mode.
- For struct: delegates to `write_nested_struct_flat`.
- For array: delegates to `write_nested_array_flat`.

When `fixed_bounds_safe` is `true`, per-field `start + length > len(record)` checks are skipped.

### 2.6 `writer/integer_parser.odin` — Zero-Trim Numeric Parsing

`parse_int_fast` and `parse_long_fast`:
- Skip leading space characters in a single pass.
- Accumulate ASCII digit values.
- Return `{0, false}` immediately on encountering a non-digit non-space character.
- The caller falls back to `trim_space_bytes` only when the fast parse fails.

### 2.7 `decimal/decimal_parser.odin` — Decimal Parsing

`parse_decimal_fast(bytes, precision, scale, rounding_mode)`:
1. Skips leading whitespace.
2. Handles optional leading sign (`+` / `-`).
3. Accumulates integer and fractional digits into `i128`.
4. If fractional digits < scale: multiplies accumulator by 10 for each missing decimal place.
5. If fractional digits > scale: applies the configured rounding mode.
6. Returns the scaled `i128` unscaled value.

`i128_to_biginteger_bytes(val, buf)`:
- Extracts 16 bytes from `i128` in big-endian order.
- Strips leading redundant sign bytes.
- Inserts a sign extension byte if the MSB of the trimmed slice conflicts with the sign.
- Copies to the target buffer, returns the byte count.

### 2.8 `writer/unsafe_row.odin` & `writer/row_builders.odin` — UnsafeRow Serialization

`UnsafeRowWriter` tracks:
- `buffer`: Target byte slice (within `batch_row_buffer`).
- `null_bitset_size`: Bytes allocated for the null bitset (`ceil(field_count/64) * 8`).
- `current_var_offset`: Current write position in the variable-width section.

Primitive writers (`row_writer_write_int`, `row_writer_write_long`, etc.) write directly into the 8-byte fixed slot. Variable-length writers (`row_writer_write_string`, `row_writer_write_decimal_large`) write data into the variable-width section and store the packed `(offset:32 | length:32)` pointer in the fixed slot. All variable-width blocks are 8-byte padded.

`UnsafeArrayWriter` follows Spark's `UnsafeArrayData` layout:
```
[element_count:8][null_bitset:N][element_values:M*elem_size][var_width_data]
```

### 2.9 `search/char_search.odin` — SIMD Delimiter Scanning

`char_search_select()` is called once at engine initialization and returns a function pointer to the best available implementation:

- `char_search_avx2` (`@(enable_target_feature="avx2")`): Loads 32-byte `simd.u8x32` vectors, broadcasts delimiter, calls `simd.extract_msbs` + `intrinsics.count_trailing_zeros` to find position.
- `char_search_sse2`: Same approach with 16-byte `simd.u8x16` vectors.
- Scalar fallback for tail bytes (fewer than 32/16 bytes remaining).

This design isolates AVX2 code into a single procedure with a compile-time attribute, keeping the main library baseline-compatible (SSE2 minimum), while still emitting `vpcmpeqb` / `vpmovmskb` instructions for the AVX2 path.

### 2.10 `ring_buffer/ring_buffer.odin` — Lock-Free Ring Buffer

`RingBuffer1Header` layout uses explicit cache-line padding between `write_ptr` and `read_ptr` to prevent false sharing between the Scala writer thread and the Odin reader:

```
capacity (8 bytes)
write_ptr (8 bytes)
_pad1 (48 bytes)       <-- fills the rest of Thread 1's cache line
read_ptr (8 bytes)
_pad2 (56 bytes)       <-- fills Odin's cache line
eof (4 bytes)
_padding (4 bytes)
full_stalls_count (8 bytes)
full_stalls_time_ns (8 bytes)
```

Space and availability are computed lock-free: `write_ptr - read_ptr` gives used bytes; `capacity - (write_ptr - read_ptr)` gives available space. Modular index: `ptr % capacity`.

### 2.11 `zlib/zlib_decompress.odin` — zlib-ng Wrapper

Wraps `zlib-ng` (a high-performance, modern fork of zlib) via Odin's foreign import system. Statically linked into the shared library at build time.

- `decompressor_init(&dec, 47)`: `windowBits = 47 = 15 + 32` enables automatic GZIP/zlib/deflate header detection.
- `decompressor_reset`: Calls `inflateReset` to reuse the decompressor state between GZIP members without freeing/reallocating internal tables.
- `decompressor_destroy`: Calls `inflateEnd`.

### 2.12 `aggregate/aggregate.odin` — Aggregate Accumulators

When `fixate_set_aggregates` is called, the engine operates in aggregate mode. Instead of emitting each parsed row, it updates `AggState` accumulators:

| Op code | Operation |
|---|---|
| 0 | `COUNT_STAR` — increments `acc_i64` unconditionally |
| 1 | `SUM` — adds the parsed field value to `acc_i64` (int/long) or `acc_i128` (decimal) or `acc_f64` (float/double) |
| 2 | `MIN` — updates if the new value is smaller |
| 3 | `MAX` — updates if the new value is larger |
| 4 | `COUNT(col)` — increments only when the field is non-null |

At EOF, `agg_emit_partial` writes a single `UnsafeRow` with the aggregate results. This feature is **not yet wired** in `FixateScanBuilder`.

---

## 3. Build System

### `fixate-core/Makefile`

| Target | Action |
|---|---|
| `all` | Build `libfixate_core.so` (host) + `fixate_generator` |
| `libfixate_core.so` | `odin build src -build-mode:shared -o:speed -no-bounds-check -disable-assert` + statically link `zlib-ng/build/libz.a` |
| `libfixate_core_arm64.so` | Cross-compile for Linux ARM64 (requires `aarch64-linux-gnu-gcc`) |
| `fixate_core.dll` | Cross-compile for Windows x64 (requires `x86_64-w64-mingw32-gcc`) |
| `libfixate_core_darwin_amd64.dylib` | Cross-compile for macOS x86_64 (requires Darwin cross-compiler) |
| `libfixate_core_darwin_arm64.dylib` | Cross-compile for macOS ARM64 (requires Darwin cross-compiler) |
| `test` | `odin test src` with zlib-ng static link |
| `clean` | Remove all built artifacts |
| `DEBUG=1` | Override to use `-o:none -debug` instead of speed flags |

The `zlib-ng` submodule is cloned and built with `cmake -DZLIB_COMPAT=ON` as a prerequisite for the shared library. Separate build directories are used for each cross-compilation target.

### Root `Makefile`

| Target | Action |
|---|---|
| `build` | `build-native` + `build-scala` |
| `build-native` | Builds all platform variants and copies to `fixate-spark/src/main/resources/natives/` |
| `build-scala` | `mvn compile` with Java 21 |
| `test` | `test-native` + `test-scala` |
| `test-native` | Odin test suite |
| `test-scala` | `mvn test` with Java 21 |
| `benchmark` | Runs `PerformanceBenchmark` main class with full Panama/preview JVM flags |
| `clean` | Clean both modules |

Benchmark variables: `BENCHMARK_SIZE` (default `0.5`), `BENCHMARK_FILES` (default `5`), `BENCHMARK_BASELINE` (default `true`).
