# Fixate: C-ABI FFI Interface Reference

This document specifies the C-ABI interface exported by `libfixate_core.so` / `libfixate_core.dylib` / `fixate_core.dll` and consumed by the Scala connector via Java Project Panama downcall handles.

All symbols are exported with `@(export)` and declared `proc "c"` (standard C calling convention). The Scala side binds each symbol using `Linker.nativeLinker().downcallHandle(...)` inside `NativeLibLoader.scala`.

---

## 1. Shared Data Structures

### 1.1 FieldDefinition (96 bytes)

```mermaid
%%{init: {'theme':'dark'}}%%
packet-beta
    0-0:   "type_code (u8) — 0=String 1=Int 2=Long 3=Struct 4=Array 5=Decimal 6=Bool 7=Double 8=Float 9=Short 10=Byte 11=Date 12=Timestamp"
    1-1:   "precision (u8) — Decimal only"
    2-2:   "scale (u8) — Decimal only"
    3-3:   "_padding (u8)"
    4-7:   "offset (u32) — byte offset in parent record"
    8-11:  "length (u32) — byte length in parent record"
    12-15: "_padding"
    16-23: "nested_fields ptr — ^FieldDefinition (Struct)"
    24-27: "field_count (u32) — child count (Struct)"
    28-31: "_padding"
    32-39: "array_element ptr — ^FieldDefinition (Array)"
    40-43: "array_count (u32) — fixed element count (Array)"
    44-47: "_padding"
    48-55: "true_value_ptr — ^u8 (Boolean)"
    56-59: "true_value_len (u32) — custom true-string length (Boolean)"
    60-63: "_padding"
    64-71: "null_value_ptr — ^u8 (per-column null sentinel)"
    72-75: "null_value_len (u32)"
    76-79: "_padding"
    80-87: "format_ptr — ^u8 (Date/Timestamp parse pattern)"
    88-91: "format_len (u32)"
    92-95: "_padding"
```

The recursive schema description passed from Scala during initialization. `FixateSchemaCompiler` builds a tree of these structs in the Panama Arena, walking the Spark `DataType` hierarchy recursively. The Scala `Layouts.FieldDefinitionLayout` Panama struct layout mirrors this exactly, and the Odin side enforces the size with `#assert(size_of(FieldDefinition) == 96)`.

> **`format` bytes for `TimestampType`.** The `format_ptr`/`format_len` bytes are the date/time pattern, but for a `TimestampType` column with a fixed `timezone` metadata they may carry a trailing NUL-delimited `\x00TZ<signed-seconds>` suffix. The native `fixdatetime` parser strips this suffix, parses the leading pattern, and subtracts the offset to produce a UTC instant — so a per-column fixed timezone is conveyed without any struct/FFI layout change. An offset token in the pattern itself (`X`/`XX`/`XXX`) instead carries a per-row offset and takes precedence. The same applies to `FixateAggDef.format_ptr`.

### 1.2 EngineConfig (64 bytes)

```mermaid
%%{init: {'theme':'dark'}}%%
packet-beta
    0-0:   "mode (u8) — 0=FailFast 1=Permissive 2=DropMalformed"
    1-1:   "blank_as_null (bool)"
    2-2:   "zero_numerics_as_null (bool)"
    3-3:   "encoding (u8) — 0=UTF-8 1=US-ASCII 2=Latin-1"
    4-4:   "decimal_rounding_mode (u8) — 0=HalfUp 1=HalfEven 2=Down"
    5-5:   "pre_touch_arena (bool)"
    6-6:   "compressed (bool) — false=plaintext (default), true=gzip/zlib inflate"
    7-7:   "_padding (1 byte)"
    8-15:  "null_guard ptr — ^u8 (nil if disabled)"
    16-23: "null_guard_len (int) — 0 if disabled"
    24-27: "corrupt_field_idx (i32) — schema index, -1 if absent"
    28-31: "_padding"
    32-39: "record_length (int) — 0 = delimited"
    40-43: "skip_header_lines (i32)"
    44-47: "skip_trailer_lines (i32)"
    48-51: "header_field_idx (i32)"
    52-55: "trailer_field_idx (i32)"
    56-59: "record_type_col_idx (i32)"
    60-60: "header_indicator (u8)"
    61-61: "trailer_indicator (u8)"
    62-62: "data_indicator (u8)"
    63-63: "_padding"
```

`compressed` reuses what was formerly a padding byte (offset 6); the struct stays 64 bytes. When
`false` (the default) the engine reads the input as plaintext and copies bytes verbatim through
`io_thread_copy_chunk`; the zlib-ng decompressor is not even initialized. When `true` the input is
treated as a gzip/zlib stream and inflated via `io_thread_decompress_chunk`. The Scala caller sets
this from the `compression` reader option (`gzip` → true, `none` → false) and fails fast in
`validateCompression()` when the declared value contradicts the file's leading magic bytes.

### 1.3 FilterDefinition (48 bytes)

```mermaid
%%{init: {'theme':'dark'}}%%
packet-beta
    0-3:   "field_idx (i32) — index in pruned schema"
    4-4:   "type_code (u8) — 0=String 1=Int 2=Long 5=Decimal 6=Bool 7=Double 8=Float 9=Short 10=Byte 11=Date"
    5-5:   "op (u8) — 0=EQ 1=LT 2=LTE 3=GT 4=GTE 5=IsNull 6=IsNotNull 7=In 8=StartsWith 9=CharLength 10=EndsWith 11=SubstringEq (Bool: EQ only)"
    6-6:   "precision (u8) — Decimal filters only"
    7-7:   "scale (u8) — Decimal filters only"
    8-11:  "val_int (i32) — integer/Date filter value"
    12-15: "_padding"
    16-23: "val_long (i64) — long value, OR f64 comparand for Float/Double"
    24-31: "val_str_ptr (^u8) — String bytes / Date format / Decimal literal"
    32-35: "val_str_len (i32) — string byte count"
    36-39: "src_offset (u32) — byte offset in raw record (original schema)"
    40-43: "src_length (u32) — byte length in raw record (original schema)"
    44-47: "_padding"
```

The `src_offset` / `src_length` fields make each filter self-describing against the **original** schema, so a filter on a column that was pruned from the output blueprint can still locate its bytes in the raw record. The Odin side enforces the size with `#assert(size_of(FilterDefinition) == 48)`.

Pushable types for comparison ops (0–4): `String`, `Int`, `Long`, `Short`, `Byte`, `Date`, `Float`, `Double`, `Decimal` accept all five comparison ops; `Boolean` accepts `EQ` only. `Short` / `Byte` reuse the integer comparison path (their values fit in `i32`, carried in `val_int`). For `Date` filters, `val_int` carries the epoch-day threshold and the **`val_str` slot is overloaded to carry the column's parse `format`** (empty ⇒ integer epoch-day); `check_date_filter` parses the field with that format and compares as epoch days. For `Float` / `Double`, the **`val_long` slot carries the f64 comparand** (Float compared at f32); `check_double_filter` parses the field with the fast-float kernel. For `Decimal`, `precision`/`scale` (offsets 6/7) plus the **literal string in `val_str`** let `check_decimal_filter` parse field and literal to the same unscaled integer and compare exactly.

Additional ops (5–8): `IsNull` (5) and `IsNotNull` (6) carry no operand (`val_int/val_long/val_str_ptr` all zero) and apply to any top-level column type. `In` (7) carries the element count in `val_int` and the value-set blob in `val_str_ptr/val_str_len`: for numeric columns (Int/Long/Short/Byte) the blob is a packed array of `val_int` little-endian i64 values; for `String` columns it is a sequence of `(i32 little-endian length, bytes)` entries. `StringStartsWith` (8) carries the prefix bytes in `val_str_ptr/val_str_len` and applies to `String` columns only.

V2 function-call leaves (9–11), compiled from `GeneralScalarExpression`/`Extract` (Proposal 00 Phase 2/3): `CHAR_LENGTH(col) <cmp> N` (9) compares the trimmed byte length against `N` in `val_int`, with the comparison sub-op (`EQ`/`LT`/…) carried in the `precision` slot — no String materialized. `ENDS_WITH(col, suffix)` (10) is a suffix memcmp from `val_str_ptr/val_str_len`. `year`/`month`/`day(dateCol) = N` (11, `SubstringEq`) is a byte-window equality on a compact `yyyyMMdd`-style format: `val_int` holds the window offset, `val_str` the zero-padded expected digits; it is declined on non-compact formats (e.g. `yyyy-MM-dd`), which stay in Spark.

`Timestamp` comparison filters (op 0–4) and nested-column filters are **not** pushed (they stay in Spark), so they never produce a `FilterDefinition`. Additional Scala-side constraints: out-of-range Int/Short/Byte literals, NaN/Infinity Float/Double literals, and filter windows exceeding `record_length` (AUDIT-D001) are also not pushed.

### 1.4 FixateAggDef (48 bytes, #packed)

```mermaid
%%{init: {'theme':'dark'}}%%
packet-beta
    0-0:  "op (u8) — 0=COUNT★ 1=SUM 2=MIN 3=MAX 4=COUNT(col)"
    1-1:  "type_code (u8) — source column FieldType"
    2-2:  "precision (u8) — source decimal precision"
    3-3:  "scale (u8) — source decimal scale"
    4-7:  "src_offset (u32) — byte offset in raw record"
    8-11: "src_length (u32) — byte length in raw record"
    12-15:"null_value_len (u32) — per-column null sentinel length (0 = none)"
    16-23:"null_value_ptr (^u8) — per-column null sentinel bytes (nil if none)"
    24-27:"format_len (u32) — Date/Timestamp parse-format length (0 = none)"
    28-31:"_pad0 (u32)"
    32-39:"format_ptr (^u8) — Date/Timestamp parse-format bytes (nil if none)"
    40-47:"_padding (u64) — reserved, must be zero"
```

`null_value_ptr` / `null_value_len` carry the per-column `null_value` sentinel and
`format_ptr` / `format_len` carry the `DateType` / `TimestampType` parse format, so a pushed
aggregate applies the **same null definition and date/timestamp parsing as the full-parse path**
— see [`fixate_set_aggregates`](#fixate_set_aggregates) and the aggregate null-semantics table.
The struct grew from 32 to 48 bytes when the format fields were added (`format_len`@24,
`_pad0`@28, `format_ptr`@32, `_padding`@40). The Odin side enforces the size with
`#assert(size_of(FixateAggDef) == 48)` (and `#assert(offset_of(FixateAggDef, format_ptr) == 32)`).

### 1.5 Ring Buffer 1 Header

```mermaid
%%{init: {'theme':'dark'}}%%
packet-beta
    0-7:    "capacity (i64) — initialized once"
    8-15:   "write_ptr (i64) — monotonic, Thread 1 (Scala)"
    16-63:  "_pad1 (48 bytes) — cache-line fill"
    64-71:  "read_ptr (i64) — monotonic, Odin engine"
    72-127: "_pad2 (56 bytes) — cache-line fill"
    128-131:"eof (i32) — set by fixate_signal_eof"
    132-135:"_padding"
    136-143:"full_stalls_count (i64) — Thread 1"
    144-151:"full_stalls_time_ns (i64) — Thread 1"
```

`write_ptr` and `read_ptr` are separated by cache-line padding to prevent false sharing. Space available: `capacity - (write_ptr - read_ptr)`. Ring index: `ptr % capacity`.

---

## 2. Exported Functions

```mermaid
%%{init: {'theme':'dark'}}%%
sequenceDiagram
    participant Scala
    participant Native as Odin Engine

    Scala->>Native: fixate_get_required_memory_size(blueprint, config, ...)
    Native-->>Scala: required bytes (int)
    Scala->>Scala: Arena.allocate(bytes, 64)
    Scala->>Native: fixate_initialize(blueprint, config, arena, ...)
    Native-->>Scala: engine handle (rawptr)
    Scala->>Native: fixate_get_raw_buffer_address(engine)
    Native-->>Scala: RB1 address (uintptr)
    Scala->>Native: fixate_set_aggregates(engine, count, defs) [optional]

    loop I/O daemon
        Scala->>Native: fixate_notify_pushed(engine)
    end

    loop batch pull
        Scala->>Native: fixate_next_rows(engine, max, ptrs, sizes)
        alt stalled
            Scala->>Native: fixate_wait_for_data(engine)
        end
    end

    Scala->>Native: fixate_signal_eof(engine)
    Scala->>Native: fixate_get_metrics(engine, out)
    Scala->>Native: fixate_get_column_cycles(engine, out)
    Scala->>Native: fixate_destroy(engine)
```

### `fixate_get_required_memory_size`

Computes the total off-heap memory required for one engine instance. Call before `fixate_initialize` to size the arena allocation.

```
fixate_get_required_memory_size(
    blueprint:         ^FieldDefinition,    -- Pruned data schema
    header_blueprint:  ^FieldDefinition,    -- Header schema (nil if none)
    trailer_blueprint: ^FieldDefinition,    -- Trailer schema (nil if none)
    config:            ^EngineConfig,
    rb1_size:          int,                 -- Ring Buffer 1 size in bytes
    limit:             i32,                 -- Row limit (-1 = unlimited)
    filter_count:      i32,
    filters:           ^FilterDefinition,   -- nil if filter_count == 0
    decode_buf_size:   int                  -- Decode buffer (local_buf) size in bytes
) -> int
```

Memory accounted for (approximate): `EngineInstance`, `RingBuffer1Header + rb1_size`, `local_buf (decode_buf_size)`, `row_buffer (max_row_size + 64 KB)`, `batch_row_buffer (4 MB)`, `ParseSchedule`, `Filter definitions`, `Col cycles array`, `Trailer pool (if configured)`, and the zlib-ng inflate state + window (allocated from the arena via a custom `zalloc`). The vestigial `rb1_temp_buf` (formerly `rb1_size` bytes for staging the wrap-around span) is gone — inflate now reads RB1 in place.

### `fixate_initialize`

Initializes the engine inside the caller-allocated arena. Returns an opaque pointer to the `EngineInstance` within the arena, which serves as the handle for all subsequent calls.

```
fixate_initialize(
    blueprint:         ^FieldDefinition,
    header_blueprint:  ^FieldDefinition,
    trailer_blueprint: ^FieldDefinition,
    config:            ^EngineConfig,
    rb1_size:          int,
    delimiter:         u8,          -- Record delimiter byte (e.g. '\n')
    arena_ptr:         rawptr,      -- Pre-allocated arena pointer
    arena_size:        int,
    limit:             i32,
    filter_count:      i32,
    filters:           ^FilterDefinition,
    decode_buf_size:   int          -- Decode buffer (local_buf) size in bytes
) -> rawptr                         -- Opaque engine handle (nil on failure)
```

Sets up Ring Buffer 1, the parse schedule, the batch row buffer, and the `decode_buf_size`-byte decode buffer (`local_buf`), and (if `pre_touch_arena` is set) pre-faults every memory page in the arena. The zlib-ng decompressor is initialized **only when `config.compressed` is `true`**; plaintext input (the default) skips decompressor setup entirely and copies raw bytes through `io_thread_copy_chunk`. The caller passes `decode_buf_size = FixateConstants.DECODE_BUFFER_SIZE` — a **fixed 1 MB**, intentionally small and decoupled from `io_buffer_size` (a larger decode buffer only raised inflate's cache-miss rate; see *§ Decode step* in `docs/design.md`); the same value must be passed to `fixate_get_required_memory_size`.

> The `pool_capacity` and `rb2_slots` parameters that earlier versions threaded through both calls (vestiges of a removed second ring buffer) have been dropped from the ABI.

### `fixate_destroy`

Tears down resources created inside the engine (specifically the zlib-ng decompressor stream via `inflateEnd`). Does not free the arena; the caller's Panama `Arena.close()` handles that.

```
fixate_destroy(engine: rawptr)
```

### `fixate_get_raw_buffer_address`

Returns the raw address of Ring Buffer 1 (header immediately followed by data). The Scala background reader maps this address to a `MemorySegment` and writes raw input bytes (plaintext or gzip) directly into the circular data region.

```
fixate_get_raw_buffer_address(engine: rawptr) -> uintptr
```

### `fixate_notify_pushed`

Posts to the internal semaphore (`rb1_sem`) to wake the Odin engine if it is waiting for data. Called by Thread 1 after each write to Ring Buffer 1.

```
fixate_notify_pushed(engine: rawptr)
```

### `fixate_signal_eof`

Marks the input stream as exhausted and posts the semaphore. The engine drains any remaining buffered bytes then stops. In aggregate mode, `agg_emit_partial` is called at this point.

```
fixate_signal_eof(engine: rawptr)
```

### `fixate_next_rows` (hot path, `isTrivial`)

The primary row-fetch downcall. Annotated `Linker.Option.isTrivial()` in Scala — no GC safepoint transition, keeping the hot path free of JVM stop-the-world overhead.

```
fixate_next_rows(
    engine:        rawptr,
    max_rows:      i32,         -- Maximum rows per call (e.g. 2048)
    out_row_ptrs:  [^]uintptr,  -- Output: UnsafeRow base addresses
    out_row_sizes: [^]i32       -- Output: UnsafeRow byte sizes
) -> i32
```

Return codes:

| Value | Meaning | Caller action |
|---|---|---|
| `> 0` | N rows ready in `out_row_ptrs` / `out_row_sizes` | Consume rows |
| `0` | EOF — no more rows | Return `false` from `next()` |
| `-1` | Parse error (FailFast triggered) | Throw `SparkException` |
| `-2` | Stalled — RB1 empty, EOF not yet signaled | Call `fixate_wait_for_data`, retry |

### `fixate_next_row` / `fixate_get_output_buffer_address` (single-row path)

The engine also exports a one-row-at-a-time path, superseded by the batch `fixate_next_rows` on the hot path but still bound by `NativeLibLoader`:

```
fixate_get_output_buffer_address(engine: rawptr) -> uintptr   -- base of the single-row output buffer (row_buffer)
fixate_next_row(engine: rawptr, out_size: ^i32) -> rawptr     -- pointer to one emitted UnsafeRow; out_size = size, 0 at EOF, -1 on error
```

`fixate_next_row` runs the cooperative loop until a single row is ready, writing it into `row_buffer` (whose base `fixate_get_output_buffer_address` returns). The batch `fixate_next_rows` is preferred — it amortizes the downcall and writes into `batch_row_buffer` — so the partition reader does not call the single-row variant.

### `fixate_wait_for_data`

Blocks on `rb1_sem` until Thread 1 pushes more data or signals EOF. Call after `fixate_next_rows` returns `-2`.

```
fixate_wait_for_data(engine: rawptr)
```

### `fixate_wait_for_space`

Blocks on `rb1_space_sem` until Ring Buffer 1 has write capacity. Provided for completeness; the Scala background reader implements its own spin-park loop rather than calling this.

```
fixate_wait_for_space(engine: rawptr)
```

### `fixate_get_metrics`

Reads telemetry counters from the engine into a `MetricsStruct`.

```
fixate_get_metrics(engine: rawptr, out: ^MetricsStruct)

MetricsStruct :: struct {
    rb1_full_stalls_count:    i64,  -- Times Thread 1 waited for RB1 to drain
    rb1_full_stalls_time_ns:  i64,  -- Total nanoseconds Thread 1 waited
    empty_stalls_count:       i64,  -- Times the Odin engine waited for RB1 input
    empty_stalls_time_ns:     i64,  -- Total nanoseconds the engine input-waited
}
```

The `empty_stalls_*` fields were formerly named `rb2_empty_stalls_*`; they have always measured the parser's input-wait stalls, never a second ring buffer. The always-zero `rb2_full_stalls_*` fields (a vestige of the removed RB2) have been deleted from the struct.

Beyond the stall counters, the engine maintains a running `uncompressed_bytes` total on the `EngineInstance` — the cumulative uncompressed (decompressed, or verbatim for plaintext) bytes produced into `local_buf`, incremented cheaply by inflate's produced bytes per step. It is surfaced per task as the `uncompressed_bytes_read` Spark custom metric (summed in the Spark SQL UI) and, for machine-readable tooling, added at `close()` to a driver-side named `LongAccumulator` (`fixate_uncompressed_bytes`) — DSv2 custom metrics do not appear as task accumulables, so the accumulator is the path benchmarks/tooling actually read.

### `fixate_get_column_cycles`

Reads per-column CPU cycle profiling counters into a caller-allocated `u64` array of length `field_count`. Used for per-column parse-time profiling in `FixateTelemetryLogger`.

```
fixate_get_column_cycles(engine: rawptr, out_cycles: ^u64)
```

### `fixate_set_predicate_nodes`

Installs the V2 predicate-tree node array post-`fixate_initialize`. `pushPredicates` (the
`SupportsPushDownV2Filters` surface) compiles each top-level `Predicate` into a flat
`FilterDefinition` leaf array (via `fixate_initialize`'s `filters` param) **plus** an AND/OR/NOT
node tree (`FilterNode[]`, 12 bytes each) that this call hands the engine. `node_count == 0` means
the predicate is a pure conjunction and the engine ANDs the leaves directly (flat-AND parity with
the legacy V1 path); a non-zero tree lets the engine short-circuit OR/NOT a row never crosses the
FFI boundary. Must be called after `fixate_initialize` and before the first `fixate_next_rows`.

```
fixate_set_predicate_nodes(
    engine:     rawptr,
    node_count: i32,
    nodes:      rawptr   -- pointer to array of FilterNode (12 bytes each)
)
```

### `fixate_set_sample`

Installs a pushed `TABLESAMPLE` (`SupportsPushDownTableSample`) as a deterministic, seed-respecting
Bernoulli sample that skips the field parse for discarded rows. Inert when the fraction is outside
`(0,1)`.

### `fixate_set_partition_short_circuit`

Enables the Proposal-04 partition short-circuit: when every active (static + runtime) predicate
references only the user-declared constant-per-file columns, a file that fails on its first record
is aborted whole rather than scanned row-by-row.

### `fixate_get_capabilities`

Reads the engine's runtime optimization tier into a caller-allocated `EngineCapabilities` struct
(48 bytes): ABI version, arch, SIMD tier, CPU-feature mask, optimized-build flag, and the
SIMD/arch name strings. Used for startup logging and ABI-skew detection.

```
fixate_get_capabilities(engine: rawptr, out: ^EngineCapabilities)
```

### `fixate_set_aggregates`

Configures aggregate-mode operation. Must be called after `fixate_initialize` and before the first `fixate_next_rows`. When `agg_count > 0`, the engine accumulates aggregate state for every DATA record instead of emitting individual rows. One partial-aggregate `UnsafeRow` is emitted at EOF. The defs are copied into a fixed-capacity inline array (`MAX_AGGS = 64`, part of the one-shot arena allocation), so the call performs no heap allocation; `agg_count` is clamped to `MAX_AGGS`.

```
fixate_set_aggregates(
    engine:    rawptr,
    agg_count: i32,
    agg_defs:  rawptr   -- pointer to array of FixateAggDef (48 bytes each, #packed)
)
```

**Supported aggregate × source type.** `COUNT(*)` references no column and is always pushable.
`COUNT(col)` covers **any leaf type** — `String`, the numerics
(`Byte`/`Short`/`Int`/`Long`/`Float`/`Double`/`Decimal`), `Date`, `Timestamp`, `Boolean` — because it
only needs null detection (the native CountCol path counts non-null values without parsing). `MIN` and
`MAX` cover the numerics plus `Date` (epoch days), `Timestamp` (epoch micros), and `Boolean`
(`false < true`). `SUM` is **numeric-only** (`Byte`/`Short`/`Int`/`Long` → `Long`, `Float`/`Double` →
`Double`); Spark disallows SUM on date/timestamp/boolean. **`Decimal SUM` is intentionally declined at
the Scala level** (`FixateAggregateCompiler.sumType` returns `None` for `DecimalType`): Spark 3.5's V2
SUM rewrite casts the pushed partial column back to the original `Decimal(p,s)` before re-summing, so
any partition partial exceeding precision `p` overflows to NULL. Spark computes decimal SUM itself with
lossless widening to `Decimal(p+10,s)`; MIN/MAX/COUNT over Decimal still push normally.
If any aggregate in the request is unsupported (distinct, GROUP BY, or an unsupported function×type
pair), the whole aggregation is declined and Spark computes it. The whole aggregation is also declined
under `mode=DROPMALFORMED` (the accumulator fast-path cannot drop a malformed record), so Spark does the
full parse + drop + aggregate; FAILFAST and PERMISSIVE push normally.

**Aggregate null semantics** (these mirror the full-parse path exactly, so a pushed aggregate
produces the same value Spark would compute over the parsed rows):

| Op | Counts / accumulates | Null behaviour |
|---|---|---|
| `COUNT(*)` | every DATA record | counts all rows, including all-null rows; never null |
| `COUNT(col)` | non-null values of the column | nulls are ignored; result never null (0 if none) |
| `SUM` / `MIN` / `MAX` | non-null values of the column | nulls ignored; returns **NULL** (not 0) when zero non-null values were seen |

A value is considered null for the aggregate when **any** of the same three conditions the
full-parse path applies hold: (1) the global `blank_as_null` / `null_guard` matches the trimmed
field, (2) the per-column `null_value` sentinel (`FixateAggDef.null_value_ptr/_len`) matches, or
(3) `zero_numerics_as_null` is set and the parsed numeric value is 0. Because
`supportCompletePushDown` is `false`, each partition emits one partial row and Spark performs the
final cross-partition merge.

---

## 3. Panama Layout Mapping

The Scala `Layouts` object defines Panama `StructLayout` instances that exactly mirror the Odin structs. Any mismatch causes silent memory corruption; the sizes listed below are enforced by compile-time `#assert` in the Odin source.

| Odin struct | Scala constant | Size |
|---|---|---|
| `FieldDefinition` | `Layouts.FieldDefinitionLayout` | 96 bytes |
| `EngineConfig` | `Layouts.EngineConfigLayout` | 64 bytes |
| `RingBuffer1Header` | `Layouts.RingBuffer1HeaderLayout` | 152 bytes |
| `FilterDefinition` | `Layouts.FilterDefinitionLayout` | 48 bytes |
| `FilterNode` | `Layouts.FilterNodeLayout` | 12 bytes |
| `EngineCapabilities` | `Layouts.EngineCapabilitiesLayout` | 48 bytes |
| `FixateAggDef` | _(serialized inline in Java loop, 48-byte stride)_ | 48 bytes |

---

## 4. Native Library Loading

`NativeLibLoader` is a Scala singleton object. It initializes at JVM class load time:

```mermaid
%%{init: {'theme':'dark'}}%%
flowchart TD
    Load["Class initialization"]:::green
    Platform["Detect os.name + os.arch\n→ platformDir + libName"]:::green
    Extract["getResourceAsStream\n/natives/platformDir/libName"]:::green
    TempFile["Files.createTempFile\nFiles.copy stream → temp"]:::green
    SysLoad["System.load(tempFile)"]:::green
    SymLookup["SymbolLookup.libraryLookup(tempFile, Arena.global())"]:::green
    Handles["linker.downcallHandle()\nfor each exported symbol"]:::green
    Error["UnsatisfiedLinkError\nat class init time"]:::green

    Load --> Platform --> Extract --> TempFile --> SysLoad --> SymLookup --> Handles
    Extract -->|not found| Error
    SysLoad -->|symbol missing| Error

    classDef green fill:#3b1f4f,stroke:#c084fc,stroke-width:2px,color:#f1f5f9
```

**Platform detection:**

| `os.name` | `os.arch` | `platformDir` | `libName` |
|---|---|---|---|
| linux | x86_64 (amd64) | `linux_x64` | `libfixate_core.so` |
| linux | arm / aarch64 | `linux_arm64` | `libfixate_core.so` |
| mac / darwin | x86_64 | `osx_x64` | `libfixate_core.dylib` |
| mac / darwin | arm / aarch64 | `osx_arm64` | `libfixate_core.dylib` |
| windows | any | `windows_x64` | `fixate_core.dll` |

All `MethodHandle` instances are eagerly bound. Any missing symbol in the loaded library causes `UnsatisfiedLinkError` during class initialization, not on the first call.

`fixate_next_rows` is bound with `Linker.Option.isTrivial()`, which tells the JVM runtime that the native call is short-lived and does not require a GC safepoint transition. This is critical for the hot-path batch pull loop to avoid JVM stop-the-world pauses.
