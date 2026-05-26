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
        SupportsPushDownV2Filters
        SupportsPushDownAggregates
        SupportsPushDownTableSample
        +pruneColumns(requiredSchema)
        +pushLimit(n) Boolean
        +pushPredicates(preds) Array~Predicate~
        +pushAggregation(agg) Boolean
        +pushTableSample(...) Boolean
        +supportCompletePushDown() false
        +build() Scan
    }
    class FixateScan:::green {
        Scan
        SupportsReportStatistics
        SupportsRuntimeV2Filtering
        +readSchema() pruned or agg partial schema
        +estimateStatistics() Statistics
        +filterAttributes() Array~NamedReference~
        +filter(predicates) runtime/DPP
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

    classDef green fill:#3b1f4f,stroke:#c084fc,stroke-width:2px,color:#f1f5f9
```

### 1.2 FixateDataSource

Entry point registered via Spark's DataSource V2 service-loader mechanism (format name `io.codeberg.hectormiguel.spark.fixate.FixateDataSource`). Does not support schema inference; `inferSchema` always throws `IllegalArgumentException` to force callers to supply `.schema(...)`.

### 1.3 FixateScanBuilder

Implements five pushdown interfaces (`SupportsPushDownRequiredColumns`, `SupportsPushDownLimit`, `SupportsPushDownV2Filters`, `SupportsPushDownAggregates`, `SupportsPushDownTableSample`). Key decisions:

- **Column pruning**: the pruned schema is stored and later forwarded to both the schema compiler and the native engine. Only pruned columns are compiled into the blueprint.
- **Limit**: `pushLimit` stores the value and normally returns `false` so Spark re-enforces the limit as a safety net (it returns `true` only when header/trailer routing is active, so the engine owns the limit and Spark drops its own operator — see the `pushLimit` doc).
- **Filters**: `pushPredicates` (the V2 `SupportsPushDownV2Filters` surface) compiles each top-level `Predicate` tree — AND/OR/NOT nodes plus comparison/IN/IS NULL/STARTS_WITH leaves — via `FixatePredicateCompiler`, which delegates leaf compilation to `FixateFilterCompiler.compilePredicateLeaf`. A top-level predicate is reported as pushed **only if its entire tree compiles** (generalizing the FIX-002 contract); anything that does not fully compile is returned as residual for Spark to evaluate post-scan, so a partially-supported predicate never silently drops rows. OR composition — which the legacy V1 list API could not express — now pushes natively as one pass. The leaf builders cover all five comparisons (`=`, `<`, `<=`, `>`, `>=`) on top-level `StringType`, `IntegerType`, `LongType`, `ShortType`, `ByteType`, `DateType`, `FloatType`, `DoubleType`, and `DecimalType`, plus `=` on `BooleanType`. Float/Double carry an f64 comparand in the `val_long` slot (Float compared at f32); Decimal carries the literal string plus the column `precision`/`scale` (offsets 6/7) so the native side parses field and literal to the same unscaled basis. `TimestampType`, nested columns, and any literal that fails to coerce (value-level `None`) are returned to Spark for post-scan evaluation.
- **Aggregates**: delegates to `FixateAggregateCompiler.compile`. Composes with filter pushdown — the native aggregate accumulator path evaluates any pushed filters before accumulating, so a pushed filter and a pushed aggregate operate over the same matching-row set. Declines (returns `false`) only when the aggregation has a GROUP BY or an unsupported function.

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

Daemon thread. Reads from Hadoop `FSDataInputStream` using a `config.ioBufferSize`-byte JVM byte array (default 4 MB). Writes into Ring Buffer 1 with wrap-around: if the write would exceed the end of the circular buffer, it is split into two `MemorySegment.copy` calls. On Ring Buffer 1 full: records the stall start time, increments `full_stalls_count` in the off-heap header, parks for 100 microseconds, retries. Calls `fixate_notify_pushed` (semaphore post) after each write. On EOF or exception, calls `fixate_signal_eof`. Exposes `getAndResetBytesRead()` (lock-free `AtomicLong`) so the Spark task thread drains it into Hadoop `FileSystem.Statistics` once per batch refill (`FixatePartitionReader.updateFileSystemBytesRead`). That is the **single source** of the task's input-bytes metric — the reader deliberately does not also call `InputMetrics.incBytesRead`, which would double-count the same bytes (FIX-006).

### 1.7 FixateSchemaCompiler

Translates the Spark schema (after pruning) to off-heap `FieldDefinition` nodes in the Panama Arena. Column offsets are resolved as follows:

1. `offset` metadata on the field (highest priority).
2. Accumulated sum of preceding field lengths (auto-offset inference).

Column lengths are resolved as:

1. `length` metadata on the field.
2. `col.<fieldName>.length` reader option.
3. `0` — causes a validation error for non-struct/non-array leaf fields.

Supported types: `StringType`, `IntegerType`, `LongType`, `StructType`, `ArrayType`, `DecimalType`, `BooleanType`, `DoubleType`, `FloatType`, `ShortType`, `ByteType`, `DateType`, `TimestampType`. Any other type throws `UnsupportedOperationException`.

Boolean fields read an optional `true_value` from field metadata and allocate an off-heap copy of those bytes for the native engine to compare against. Every leaf field also carries optional `null_value` (per-column null sentinel) and `format` (Date/Timestamp parse pattern) strings copied off-heap. `DateType` / `TimestampType` are parsed with `fixdatetime` (`datetime/datetime.odin`) using a **general** `format` pattern (any token combination + literals/quotes, leap-year-validated), falling back to integer epoch parsing when no `format` is supplied. For `TimestampType`, the timezone is resolved by `FixateSchemaCompiler.effectiveTimestampFormat(format, timezone)`: if `format` has no offset token and a fixed-offset `timezone` metadata is present, a `\x00TZ<seconds>` suffix is appended to the off-heap format bytes (the native parser strips and subtracts it); DST-bearing IANA zones are rejected with a clear error. The same helper is reused by `FixateAggregateCompiler` so MIN/MAX/COUNT over a Timestamp column share the instant.

### 1.8 FixateAggregateCompiler

Translates a `Aggregation` (DSv2 aggregate expression) into a `FixateAggSpec`, or returns `None` if any part is unsupported:

- GROUP BY must be empty.
- Each aggregate must be one of: non-distinct `CountStar`, non-distinct `Count(col)`, non-distinct `Sum`, `Min`, `Max`.
- The source column's type must be supported for that aggregate:
  - `COUNT(*)` references no column (always supported).
  - `COUNT(col)` (`fieldType`): **any leaf type** — `String`, the numerics, `Date`, `Timestamp`, `Boolean` — since it only needs null detection (the native CountCol path counts non-null values without parsing).
  - `MIN` / `MAX` (`isMinMaxable`): the numerics (`Byte`, `Short`, `Integer`, `Long`, `Float`, `Double`, `Decimal`) plus `Date` (compared as epoch days), `Timestamp` (compared as epoch micros), and `Boolean` (`false < true`).
  - `SUM` (`sumType`): `Byte`/`Short`/`Integer`/`Long` (→ `Long`) and `Float`/`Double` (→ `Double`). **`Decimal SUM` is intentionally declined** (`sumType` returns `None` for `DecimalType`): Spark 3.5's V2 SUM rewrite casts the pushed partial back to the source `Decimal(p,s)` before re-summing, causing any partition partial exceeding precision `p` to overflow to NULL. Spark computes decimal SUM itself with lossless widening. Spark disallows SUM on `Date`/`Timestamp`/`Boolean`, so those return `None` and decline the whole pushdown.

The partial-aggregate output schema follows Spark's own rules for intermediate types (e.g., `SUM(IntegerType)` → `LongType`; `SUM(FloatType)`/`SUM(DoubleType)` → `DoubleType`) so that Spark's final-merge step lines up correctly. `MIN`/`MAX` keep the source data type.

Each `FixateAggDef` also carries the source column's `null_value` field metadata (a per-column null sentinel) and, for `Date`/`Timestamp` columns, the `format` parse pattern. `FixatePartitionReader.setupAggregates()` serializes these into the 48-byte `FixateAggDef` array (`null_value_len` at offset 12, `null_value_ptr` at offset 16, `format_len` at offset 24, `format_ptr` at offset 32; each sentinel/format string copied to its own arena segment), so the native accumulator applies the same null definition and date/timestamp parsing as the full-parse path.

### 1.9 FixateFilterCompiler

Compiles V2 `Predicate` leaves into `PushedFilter` case class instances (`compilePredicateLeaf`), which `FixatePredicateCompiler` assembles into a `PredicateProgram` (leaf list + AND/OR/NOT node tree). `FixatePartitionReader` then serializes the leaves into off-heap `FilterDefinition` structs and the nodes into `FilterNode` structs. (The V1-shaped `compileOne` / `compileFilters` entry points over `sources.Filter` still exist and share the same per-type leaf builders, but the scan builder drives the V2 `pushPredicates` path.)

| Spark filter | op code | Supported column types |
|---|---|---|
| `EqualTo` | 0 | String, Int, Long, Short, Byte, Date, Float, Double, Decimal, **Boolean** |
| `LessThan` | 1 | String, Int, Long, Short, Byte, Date, Float, Double, Decimal |
| `LessThanOrEqual` | 2 | String, Int, Long, Short, Byte, Date, Float, Double, Decimal |
| `GreaterThan` | 3 | String, Int, Long, Short, Byte, Date, Float, Double, Decimal |
| `GreaterThanOrEqual` | 4 | String, Int, Long, Short, Byte, Date, Float, Double, Decimal |
| `IsNull` | 5 | any top-level column |
| `IsNotNull` | 6 | any top-level column |
| `In` | 7 | Int, Long, Short, Byte (packed little-endian i64 blob), String ((i32 length, bytes) entries) |
| `StringStartsWith` / `STARTS_WITH` | 8 | String (prefix in `val_str`) |
| `CHAR_LENGTH(col) <cmp> N` | 9 | String (trimmed byte length vs `N` in `val_int`; the comparison sub-op — `=`,`<`,`<=`,`>`,`>=` — rides in the `precision` slot, no String materialized) |
| `ENDS_WITH(col, suffix)` | 10 | String (suffix memcmp from `val_str`) |
| `year`/`month`/`day(dateCol) = N` | 11 | Date (`SubstringEq`: a byte-window equality on a compact `yyyyMMdd`-style format — the window offset in `val_int`, the zero-padded expected digits in `val_str`; declined on non-compact formats like `yyyy-MM-dd`) |

These last three are V2 `GeneralScalarExpression` / `Extract` function-call leaves (Proposal 00 Phase 2/3), compiled by `compilePredicateLeaf` and exercised in `PredicatePushdownSpec`. `Short` / `Byte` reuse the integer comparison path (their values fit in `i32`). `Date` filters carry the epoch-day threshold in `val_int` and overload the `val_str` slot to hold the column's parse `format` (empty ⇒ integer epoch-day). `Float` / `Double` carry the comparand as an f64 in the `val_long` slot (Float compared at f32). `Decimal` carries the literal in `val_str` plus the column `precision`/`scale` (offsets 6/7) and compares field vs literal as unscaled integers. `Boolean` is equality-only. `Timestamp` comparison filters and nested-column filters are **not** pushed and stay in Spark. Additional constraints: out-of-range Int/Short/Byte literals return `None` (not pushed); `-0.0` Double/Float literals are normalized to `+0.0`; NaN/Infinity literals are not pushed; filter windows where `offset + length > record_length` are not pushed (AUDIT-D001).

### 1.10 NativeLibLoader

Singleton object. Loaded at JVM class initialization time. Performs platform detection from `os.name` and `os.arch` system properties, extracts the matching native library from the JAR to a temp file, loads it with `System.load`, and creates `MethodHandle` instances for all exported symbols via `Linker.nativeLinker().downcallHandle`. All handles are eagerly created; any missing symbol causes `UnsatisfiedLinkError` at load time rather than at the first call.

`fixate_next_rows` is annotated `Linker.Option.isTrivial()`: no GC safepoint transition on the JVM side, keeping the hot-path batch pull free of stop-the-world overhead.

### 1.11 Layouts

Panama `StructLayout` definitions that exactly mirror the Odin structs:

| Layout constant | Odin struct | Size |
|---|---|---|
| `FieldDefinitionLayout` | `FieldDefinition` | 96 bytes |
| `EngineConfigLayout` | `EngineConfig` | 64 bytes |
| `OutputRowSlotLayout` | _(output row slot)_ | 16 bytes |
| `RingBuffer1HeaderLayout` | `RingBuffer1Header` | 152 bytes (cache-line padded) |
| `FilterDefinitionLayout` | `FilterDefinition` (leaf comparison) | 48 bytes |
| `FilterNodeLayout` | `FilterNode` (V2 predicate-tree node) | 12 bytes |
| `EngineCapabilitiesLayout` | `EngineCapabilities` | 48 bytes |
| _(no dedicated layout; serialized inline at 48-byte stride)_ | `FixateAggDef` | 48 bytes |

`EngineConfigLayout` carries `compressed` (`JAVA_BOOLEAN`) at byte offset 6 — formerly a padding byte — followed by one padding byte; the struct remains 64 bytes. `FixatePartitionReader.setupBlueprintsAndConfig()` writes it from the `compression` reader option. The 12-byte `FilterNodeLayout` (`kind` at offset 0; `child_a`/`child_b` at 4/8) carries the AND/OR/NOT predicate tree the V2 `pushPredicates` path emits alongside the flat `FilterDefinition` leaf array; for a pure-conjunction predicate the node array is empty and the engine ANDs the leaves directly. The 48-byte `FixateAggDef` carries `null_value_len` (offset 12) / `null_value_ptr` (offset 16) for the per-column null sentinel and `format_len` (offset 24) / `format_ptr` (offset 32) for the `Date`/`Timestamp` parse format, both feeding aggregate null- and date-parity.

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

    classDef orange fill:#1e3a5f,stroke:#60a5fa,stroke-width:2px,color:#f1f5f9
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
| `fixate_set_aggregates` | Configures aggregate mode (copies the 48-byte `FixateAggDef` array, incl. per-column null sentinels and Date/Timestamp parse formats, into the inline `MAX_AGGS`-capacity state). Must be called after `fixate_initialize` and before the first `fixate_next_rows`. |
| `fixate_set_predicate_nodes` | Installs the V2 predicate-tree node array (AND/OR/NOT over the leaf `FilterDefinition`s) post-initialize, so `pushPredicates` can push a boolean tree the flat leaf array cannot express. `node_count == 0` ⇒ the engine ANDs the leaves directly. |
| `fixate_set_sample` | Installs the pushed `TABLESAMPLE` fraction + seed (deterministic Bernoulli, parse-skipping) post-initialize. |
| `fixate_set_partition_short_circuit` | Enables the Proposal-04 partition short-circuit: when every active predicate references only declared constant-per-file columns, a non-matching file is aborted after its first record. |
| `fixate_get_capabilities` | Reads the engine's runtime optimization tier (ABI version, arch, SIMD tier, CPU features, build flags) into an `EngineCapabilities` struct for startup logging / ABI-skew detection. |
| `fixate_next_row` / `fixate_get_output_buffer_address` | Legacy single-row path: `fixate_next_row` emits one `UnsafeRow` into `row_buffer` per call; `fixate_get_output_buffer_address` returns that buffer's base. Bound by `NativeLibLoader` but superseded by the batch `fixate_next_rows` (the reader uses the batch path only). |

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
| `local_buf` | Decode output buffer (inflate output / verbatim copy), a **fixed 1 MB** (`FixateConstants.DECODE_BUFFER_SIZE`), threaded in as `decode_buf_size`; intentionally small and decoupled from `io_buffer_size` |
| `row_buffer` | Single-row scratch buffer (`max_row_size + 64 KB`) |
| `batch_row_buffer` | 4 MB batch buffer; UnsafeRows written contiguously, 8-byte aligned |
| `dec` / `dec_initialized` | zlib-ng decompressor state; initialized only when `config.compressed` (gzip). Plaintext input copies bytes verbatim and never sets these up. |
| `fixed_bounds_safe` | When `true`, per-field bounds checks are skipped on the hot path |
| `filters` / `filter_count` | Compiled pushed filter array |
| `agg_mode` / `agg_defs` / `agg_states` | Aggregate accumulator state |
| `dispatch` | `Dispatch` table of kernels resolved once at init: `char_search` (best SIMD delimiter scanner), `parse_long`, `parse_f64`, `parse_decimal`. The hot loops call through `eng.dispatch.<kernel>` (replaced the old single `char_search_fn` field). |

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

**Compression** (`EngineConfig.compressed: bool`, byte offset 6 — formerly a padding byte, struct stays 64 bytes):
- `false` (default) — input is plaintext; bytes are copied verbatim through `io_thread_copy_chunk`.
- `true` — input is gzip/zlib; bytes are inflated through `io_thread_decompress_chunk` (zlib-ng, `windowBits = 47`).

### 2.3 Blueprint & ParseSchedule (`blueprint/blueprint.odin`)

`FieldDefinition` (96 bytes, `#assert`-enforced) is the recursive schema tree. Each node carries `type_code`, `offset`, `length`, and type-specific fields (`nested_fields` + `field_count` for structs; `array_element` + `array_count` for arrays; `precision` + `scale` for decimals; `true_value_ptr` + `true_value_len` for booleans), plus the common `null_value_ptr` + `null_value_len` (per-column null sentinel) and `format_ptr` + `format_len` (Date/Timestamp parse pattern) carried on every leaf.

`build_parse_schedule` flattens the tree into a sequential `ParseInstruction` slice. Each instruction contains the same fields as `FieldDefinition` plus `nested_start` and `nested_count` indices to locate child instructions within the same flat slice. The hot path iterates this flat array rather than recursing, improving branch predictability and cache locality.

`calculate_max_row_size` recursively computes the worst-case serialized UnsafeRow byte size for buffer allocation.

### 2.4 Parser Loop (`parser/`)

**Decode step (compression-aware).** `fixate_next_row_loop_step` branches on `config.compressed`:

- **`io_thread_decompress_chunk`** (gzip) — drains available bytes from Ring Buffer 1 using `rb1_unread_data`, then `io_thread_setup_stream_inputs` points zlib's `next_in` **directly** at the contiguous RB1 span up to the ring boundary (no staging copy). When the unread span wraps the ring, the wrapped tail is consumed on the next call once the read index wraps to `0`. Decompressed bytes accumulate in `local_buf` up to `local_write_offset`. (The former path copied the *entire* unread span into an `rb1_temp_buf` on every inflate step — a hundreds-fold memcpy amplification that scaled with `rb1_size`; `rb1_temp_buf` has been removed. See *§ Decode step* in `docs/design.md` for the perf measurement.)
- **`io_thread_copy_chunk`** (plaintext, default) — the bytes in Ring Buffer 1 *are* the records, so they are copied verbatim into `local_buf` (handling the ring wrap-around) instead of inflated. The read pointer is advanced and the space semaphore posted exactly as in the inflate path. The decompressor is never initialized when `config.compressed == false`.

**`io_thread_ensure_buffer_space`** — when `local_buf` is nearly full, shifts the unprocessed portion (from `local_read_offset` to `local_write_offset`) to the front.

**`parse_next_record`** — identifies the next complete record in `local_buf`:
- Delimited mode: calls `eng.dispatch.char_search` to find the delimiter.
- Fixed-width mode: slices `record_length` bytes.
- Validates record length when `record_length > 0`.
- Dispatches to `write_data_row` (normal records) or header/trailer routing.

### 2.5 Field Parsers (`writer/field_parsers_flat.odin`)

`parse_field_flat` is the hot-path entry point driven by the flat `ParseSchedule`. It executes a single `#partial switch` on `inst.type_code`, then:

1. Calls `is_field_null` (blank-as-null + global null guard) after trimming, then checks the per-column `null_value` sentinel.
2. For numerics: calls `eng.dispatch.parse_long` (`parse_long_fast`), validates bounds, optionally applies `zero_numerics_as_null`.
3. For float/double: calls `eng.dispatch.parse_f64` (`parse_f64_fast`).
4. For decimal: calls `decimal.parse_decimal_fast` with precision, scale, and rounding mode.
5. For date/timestamp: when `format_len > 0`, calls the `fixdatetime` parser with the pattern (producing epoch-days `i32` / epoch-micros `i64`); otherwise parses the field as an integer epoch value.
6. For struct: delegates to `write_nested_struct_flat`.
7. For array: delegates to `write_nested_array_flat`.

When `fixed_bounds_safe` is `true`, the per-field `start + length > len(record)` check is skipped.

### 2.6 Integer Parser (`writer/integer_parser.odin`)

`parse_long_fast` (the default behind `eng.dispatch.parse_long`) parses a sign then accumulates digits in a single pass, returning `{0, false}` immediately on any non-digit character. It uses **SWAR — 8 ASCII digits per 64-bit word**: `swar_all_digits` branchlessly validates that a little-endian-loaded word is all digits, and `parse_8_digits_swar` masks each byte to its low nibble and folds adjacent 1→2→4→8 digit groups with three multiply/shift steps; a word containing a non-digit breaks out to the scalar tail loop. The SWAR path is gated on `ODIN_ENDIAN == .Little` (the digit-fold constants assume that byte order). `parse_long_fast` also **skips the per-digit overflow-guard divide for ≤18-digit inputs** (10^18 − 1 < i64 max cannot overflow), keeping the precise per-digit guard only for 19+ digit inputs — the common fixed-width numeric case avoids a hardware divide per digit.

### 2.7 Decimal Parser (`decimal/decimal_parser.odin`)

Generic over the accumulator type via Odin's parametric procedures (`T = i64` for precision ≤ 18, `T = i128` for precision > 18). The dispatch point `parse_decimal_fast` selects the accumulator based on precision before calling `parse_decimal_generic`. A precomputed `POWERS_OF_10[39]` table avoids repeated multiplication during scale alignment. After digit accumulation, `decimal_apply_padding` multiplies the accumulator for missing fractional digits, and `decimal_apply_rounding` adjusts the last digit according to the configured mode.

`i128_to_biginteger_bytes` converts the signed `i128` result to Java `BigInteger` format: 16 bytes big-endian, leading redundant sign bytes stripped, a sign-extension byte prepended when the MSB of the trimmed slice conflicts with the actual sign.

### 2.8 UnsafeRow Serialization (`writer/unsafe_row.odin`, `writer/row_builders.odin`)

`UnsafeRowWriter` tracks a target byte slice (within `batch_row_buffer`), `null_bitset_size` (bytes for the null bitset: `ceil(field_count/64) * 8`), and `current_var_offset` (next write position in the variable-width section).

- **Primitive writers** (`row_writer_write_int`, `row_writer_write_long`, etc.) write directly into the 8-byte fixed slot at `null_bitset_size + fieldIndex * 8`.
- **Variable-length writers** (`row_writer_write_string`, `row_writer_write_decimal_large`) append data to the variable-width section and store a packed `(offset:32 | length:32)` word in the fixed slot. Each variable-width block is padded to an 8-byte boundary.
- `row_writer_write_null` sets bit `fieldIndex` in the null bitset and writes zero to the fixed slot.

**Null-bitset invariant (write-exactly-once).** `row_writer_init` zeroes the entire null bitset once (nested arrays via `write_nested_array_init`). **Every field is written exactly once — a value OR a null, never both** — and the typed `row_writer_write_*` procedures therefore **do not clear the per-field null bit** (it is already 0). Only `row_writer_write_null` *sets* a bit. This removed a per-field read-modify-write on a hot cache line (measurable at 100+ columns/row) and the write-after-write hazard between adjacent same-word field writes. The corollary: row builders must null only the fields a record type does **not** populate, never "null all then overwrite" — pre-nulling a field that is later given a value would leave it marked null (a real bug, since fixed, in `write_header_row` / `write_trailer_row`).

`UnsafeArrayWriter` follows Spark's `UnsafeArrayData` layout: an 8-byte element count header, a null bitset, fixed element slots, and a variable-width section.

### 2.9 SIMD Delimiter Scanner (`search/char_search.odin`)

`char_search_select()` is called once at engine initialization and returns a function pointer:

- **`char_search_avx512`** (`@(enable_target_feature="avx512f,avx512bw,avx512vl")`): Broadcasts delimiter into `simd.u8x64`, loads 64-byte chunks, calls `simd.lanes_eq` for equality, extracts a 64-bit lane mask via `simd.extract_msbs`, finds first match position with `intrinsics.count_trailing_zeros`. `avx512vl` is required because the 64-lane compare legalizes through 256-bit masked compares.
- **`char_search_avx2`** (`@(enable_target_feature="avx2")`): Broadcasts delimiter into `simd.u8x32`, loads 32-byte chunks, calls `simd.lanes_eq` for equality, extracts MSB mask via `simd.extract_msbs`, finds first match position with `intrinsics.count_trailing_zeros`.
- **`char_search_simd128`**: Same with `simd.u8x16` (SSE2 on x86, NEON on ARM64).
- **`char_search_scalar`**: Byte-by-byte fallback.

Platform selection (**AVX-512 (64B) → AVX2 (32B) → SSE2 (16B) → scalar, chosen at init by CPUID** via `core:sys/info`): on `amd64`, AVX-512 when `avx512f` + `avx512bw` + `avx512vl` are all present at runtime, else AVX2 if available, else SSE2. On `arm64`, always the 128-bit path. The same order also drives the per-call `char_search_dispatch`. Selection is purely runtime — the shared library still builds for baseline x86-64 and only executes the AVX-512 instructions on capable CPUs.

### 2.10 Ring Buffer 1 (`ring_buffer/ring_buffer.odin`)

`RingBuffer1Header` uses explicit cache-line padding between `write_ptr` and `read_ptr` to prevent false sharing between Thread 1 (writer) and the Odin engine (reader). Both pointers are monotonically increasing byte counters accessed with acquire/release atomics. Modular ring index: `ptr % capacity`.

`rb1_unread_data` returns `write_ptr - read_ptr`. `rb1_space_available` returns `capacity - (write_ptr - read_ptr)`.

### 2.11 zlib-ng Wrapper (`zlib/zlib_decompress.odin`)

Wraps zlib-ng (a high-performance fork of zlib) via Odin's `foreign import` system. Statically linked into the shared library at build time, compiled with AVX-512. zlib-ng runtime-dispatches AVX-512 variants relevant to the inflate/decompression path on capable CPUs — `inflate_fast_avx512`, `chunkmemset_safe_avx512`, and `crc32_vpclmulqdq_avx512` (gzip's CRC32 over decompressed bytes), plus `adler32_avx512` for zlib streams — via its own per-file `-mavx512*` flags gated by its own CPUID dispatch, so nothing needs enabling. (`compare256_avx512` / `longest_match_avx512` also exist but are deflate-only and not used by Fixate's read path.)

- `decompressor_init(&dec, 47)`: `windowBits = 15 + 32 = 47` enables automatic GZIP/zlib/deflate header detection.
- `decompressor_reset`: Calls `inflateReset` to reuse the decompressor between GZIP members without reallocating internal tables.
- `decompressor_destroy`: Calls `inflateEnd`.

### 2.12 Aggregate Accumulators (`aggregate/aggregate.odin`)

`agg_update_record` is called from `parse_next_record` for each DATA record when `agg_mode` is active. It iterates the `agg_defs` array and updates the corresponding `AggState` accumulator. Integral types (`Byte`/`Short`/`Int`/`Long`) and the ordered date/time/boolean types fold through the `i64` accumulator: `Date` parses to epoch days and `Timestamp` to epoch micros via the column's `format` (`def.format_ptr/_len`, integer epoch fallback when absent), and `Boolean` parses as `0`/`1` so MIN yields `false` and MAX yields `true`. `Decimal` uses the decimal parser (`acc_i128`) and `Float`/`Double` use `eng.dispatch.parse_f64` (`parse_f64_fast`, `acc_f64`). It applies the **same null definition as the full-parse path** before accumulating, in order: global `blank_as_null` / `null_guard` (`is_field_null`), the per-column `null_value` sentinel (`def.null_value_ptr/_len`), and `zero_numerics_as_null` (a parsed numeric `0` becomes null; this does not apply to booleans). `COUNT(*)` counts every DATA record (including all-null rows); `COUNT(col)` and `SUM/MIN/MAX` ignore nulls. `SUM` is reached only for numeric types; for non-numeric columns only `COUNT(col)`/`MIN`/`MAX` accumulate.

The accumulator state lives inline in `EngineInstance` (`agg_defs` / `agg_states`, fixed capacity `MAX_AGGS = 64`), so it is part of the one-shot arena allocation and `fixate_set_aggregates` performs no heap allocation.

`agg_emit_partial` is called exactly once at EOF. It builds a single `UnsafeRow` with the partial aggregate results: `COUNT*` and `COUNT(col)` use `row_writer_write_long` (always non-null, even for zero counts); `SUM/MIN/MAX` write **NULL** (not 0) when `state.seen == false`, i.e. over zero non-null values. The MIN/MAX writer matches the source type — `Int`/`Date` as `i32`, `Long`/`Timestamp` as `i64`, `Boolean` emitted as a boolean from the `0`/`1` accumulator. Decimal MIN/MAX emit the `acc_i128` value using `row_writer_write_long` (precision ≤ 18) or `row_writer_write_decimal_large` (precision > 18). Decimal SUM is intentionally declined at the Scala level (see `FixateAggregateCompiler.sumType`), so the native Decimal SUM accumulator path is never exercised in production, but it is present with M5 overflow detection for correctness if called directly. The completed row pointer is returned to Spark as the sole output of the partition; Spark merges partials across partitions (`supportCompletePushDown = false`).

---

## 3. Build System

### fixate-core/Makefile

| Target | Action |
|---|---|
| `all` | `libfixate_core.so` (host) + `fixate_generator` |
| `libfixate_core.so` | `odin build src -build-mode:shared -o:speed -no-bounds-check -disable-assert -microarch:x86-64-v3`, link `zlib-ng/build/libz.a` and `-lpthread`. The `-microarch:x86-64-v3` flag (Haswell 2013+ / AMD Excavator 2015+) enables BMI/BMI2/FMA in scalar code; SIMD paths are still selected at runtime by CPUID. ARM64/Windows/macOS cross targets do not inherit this flag. |
| `libfixate_core_amd64.so` | Cross-compile for x86_64 Linux from a non-x86 host (skipped when the host is already x86_64; requires `x86_64-linux-gnu-gcc`) |
| `libfixate_core_arm64.so` | Cross-compile for Linux ARM64 (requires `aarch64-linux-gnu-gcc`) |
| `fixate_core.dll` | Cross-compile for Windows x64 (requires `x86_64-w64-mingw32-gcc`) |
| `libfixate_core_darwin_amd64.dylib` | Cross-compile for macOS x86_64 (requires Darwin cross-compiler) |
| `libfixate_core_darwin_arm64.dylib` | Cross-compile for macOS ARM64 (requires Darwin cross-compiler) |
| `test` | `odin test src` with zlib-ng static link |
| `clean` | Remove all built artifacts |
| `DEBUG=1` | Override to use `-o:none -debug` instead of speed flags |

zlib-ng is a **git submodule** (`fixate-core/zlib-ng`, pinned in `.gitmodules`; the Makefile falls back to a `--depth 1` clone only if the submodule dir is empty) and is **statically linked** into the engine (the `.so` foreign-imports `zlib-ng/build/libz.a`, no dynamic `libz.so.1`). It is built via CMake with `-DZLIB_COMPAT=ON -DBUILD_TESTING=OFF -DCMAKE_POSITION_INDEPENDENT_CODE=ON -DCMAKE_BUILD_TYPE=Release` — the PIC flag is what lets the static archive link into the shared object. Separate CMake build directories (`build`, `build-arm64`, `build-win64`) are used per target.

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

Benchmark variables: `BENCHMARK_SIZE` (default `0.5` GB), `BENCHMARK_FILES` (default `5`), `BENCHMARK_BASELINE` (default `true`, wired to `-Dbenchmark.run.baseline` — Baseline 1, naive substring), `BENCHMARK_BASELINE2` (default `false`, wired to `-Dbenchmark.run.baseline2` — Baseline 2, optimized hand-rolled JVM parser), `BENCHMARK_LAYOUT` (default `nested`, wired to `-Dbenchmark.layout`: `flat` or `nested`). `PerformanceBenchmark` also reads `-Dbenchmark.phases` (default `1,2,3,4,5,6,7,8,9,10`). The two baseline flags are independent.

`scripts/perf_analyze.py` is a dev tool for streamlined native perf-data analysis. It processes a `perf.data` file (and optional `perf stat` output) and emits a Markdown report covering per-event self-time filtered to the native `.so`, call-graph top callers, and instruction-level annotate hotspots for selected symbols.
