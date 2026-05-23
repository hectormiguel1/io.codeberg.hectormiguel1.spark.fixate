# Fixate: C-ABI FFI Interface Reference

This document specifies the C-ABI interface exported by `libfixate_core.so` / `libfixate_core.dylib` / `fixate_core.dll` and consumed by the Scala connector via Java Project Panama downcall handles.

All symbols are exported with `@(export)` and declared `proc "c"` (standard C calling convention). The Scala side binds each symbol using `Linker.nativeLinker().downcallHandle(...)` inside `NativeLibLoader.scala`.

---

## 1. Shared Data Structures

### FieldDefinition (64 bytes, matches `Layouts.FieldDefinitionLayout`)

The recursive schema description passed from Scala to native during initialization.

```odin
FieldDefinition :: struct {
    type_code:      FieldType,  // u8: 0=String, 1=Int, 2=Long, 3=Struct, 4=Array,
                                //     5=Decimal, 6=Boolean, 7=Double, 8=Float,
                                //     9=Short, 10=Byte, 11=Date, 12=Timestamp
    precision:      u8,         // Decimal precision (type_code == 5 only)
    scale:          u8,         // Decimal scale (type_code == 5 only)
    _padding:       u8,         // Alignment padding
    offset:         u32,        // Byte offset of this field within the parent record
    length:         u32,        // Byte length of this field within the parent record
    nested_fields:  [^]FieldDefinition, // Pointer to child fields (Struct types)
    field_count:    u32,        // Number of child fields (Struct types)
    array_element:  ^FieldDefinition,   // Element definition (Array types)
    array_count:    u32,        // Fixed element count (Array types)
    true_value_ptr: [^]u8,      // Pointer to custom true-string bytes (Boolean)
    true_value_len: u32,        // Length of custom true-string (Boolean)
}
```

### EngineConfig (64 bytes, matches `Layouts.EngineConfigLayout`)

Configuration struct passed from Scala during initialization.

```odin
EngineConfig :: struct {
    mode:                  ParseMode,    // u8: 0=FailFast, 1=Permissive, 2=DropMalformed
    blank_as_null:         bool,         // Treat whitespace-only fields as null
    zero_numerics_as_null: bool,         // Treat numeric 0 as null
    encoding:              EncodingType, // u8: 0=UTF-8, 1=US-ASCII, 2=Latin-1
    decimal_rounding_mode: RoundingMode, // u8: 0=HalfUp, 1=HalfEven, 2=Down
    pre_touch_arena:       bool,         // Pre-fault memory pages on init
    _padding:              [2]u8,
    null_guard:            [^]u8,        // Pointer to null sentinel bytes (nil if none)
    null_guard_len:        int,          // Length of null sentinel (0 if none)
    corrupt_field_idx:     i32,          // Schema index for corrupt-record column (-1 if none)
    record_length:         int,          // Fixed record length in bytes (0 = delimited)
    skip_header_lines:     i32,          // Number of leading lines to treat as header
    skip_trailer_lines:    i32,          // Number of trailing lines to treat as trailer
    header_field_idx:      i32,          // Schema index of "header" column (-1 if none)
    trailer_field_idx:     i32,          // Schema index of "trailer" column (-1 if none)
    record_type_col_idx:   i32,          // Schema index of record-type indicator column (-1 if none)
    header_indicator:      u8,           // First byte that identifies a header line
    trailer_indicator:     u8,           // First byte that identifies a trailer line
    data_indicator:        u8,           // First byte that identifies a data line
}
```

### FilterDefinition (40 bytes, matches `Layouts.FilterDefinitionLayout`)

One pushed filter compiled from a Spark `sources.Filter`.

```odin
FilterDefinition :: struct {
    field_idx:   i32,       // Index of the field in the pruned schema
    type_code:   FieldType, // u8: currently String(0), Int(1), or Long(2)
    op:          FilterType,// u8: EqualTo(0), LessThan(1), LessThanOrEqual(2),
                            //     GreaterThan(3), GreaterThanOrEqual(4)
    val_int:     i32,       // Integer filter value (IntegerType filters)
    val_long:    i64,       // Long filter value (LongType filters)
    val_str_ptr: [^]u8,     // Pointer to string filter bytes (StringType filters)
    val_str_len: i32,       // Length of string filter bytes
}
```

### Ring Buffer 1 Header (off-heap, cache-line padded)

Shared control block for the compressed-input ring buffer. Scala writes `write_ptr`; Odin reads from it and writes `read_ptr`. Both are monotonically increasing byte counters.

```
Offset   Field              Type    Updated by
0        capacity           i64     Initialized once
8        write_ptr          i64     Thread 1 (Scala)
16–63    _pad1 (48 bytes)   —
64       read_ptr           i64     Odin engine
72–127   _pad2 (56 bytes)   —
128      eof                i32     Scala (via fixate_signal_eof)
132      _padding           i32
136      full_stalls_count  i64     Thread 1 (Scala)
144      full_stalls_time_ns i64    Thread 1 (Scala)
```

---

## 2. Exported Functions

### `fixate_get_required_memory_size`

Computes the total off-heap memory required for the engine instance. Call this before `fixate_initialize` to allocate the arena.

```
fixate_get_required_memory_size(
    blueprint:        ^FieldDefinition,   // Pruned data schema
    header_blueprint: ^FieldDefinition,   // Header schema (nil if none)
    trailer_blueprint:^FieldDefinition,   // Trailer schema (nil if none)
    config:           ^EngineConfig,
    pool_capacity:    i32,                // Unused (reserved)
    rb1_size:         int,                // Ring Buffer 1 size in bytes
    rb2_slots:        int,                // Output slot count (unused in current impl)
    limit:            i32,                // Row limit (-1 = unlimited)
    filter_count:     i32,                // Number of filters
    filters:          ^FilterDefinition   // Filter array (nil if filter_count == 0)
) -> int                                 // Required bytes
```

### `fixate_initialize`

Initializes the engine inside the caller-allocated arena. Returns an opaque pointer to the `EngineInstance` within the arena, used as the handle for all subsequent calls.

```
fixate_initialize(
    blueprint:        ^FieldDefinition,
    header_blueprint: ^FieldDefinition,
    trailer_blueprint:^FieldDefinition,
    config:           ^EngineConfig,
    pool_capacity:    i32,
    rb1_size:         int,
    rb2_slots:        int,
    delimiter:        u8,               // Record delimiter byte (e.g. '\n')
    arena_ptr:        rawptr,           // Pre-allocated arena pointer
    arena_size:       int,              // Arena size in bytes
    limit:            i32,
    filter_count:     i32,
    filters:          ^FilterDefinition
) -> rawptr                            // Opaque engine handle (nil on failure)
```

### `fixate_destroy`

Cleans up resources created inside the engine (decompressor stream). Does not free the arena itself; the caller's Panama Arena closure handles that.

```
fixate_destroy(engine: rawptr)
```

### `fixate_get_raw_buffer_address`

Returns the raw address of Ring Buffer 1 (header + data). The Scala background reader maps this address to a `MemorySegment` and writes compressed bytes directly into it.

```
fixate_get_raw_buffer_address(engine: rawptr) -> uintptr
```

### `fixate_notify_pushed`

Posts to the internal semaphore (`rb1_sem`) to wake the engine if it is waiting for data. Called by Thread 1 after each write to Ring Buffer 1.

```
fixate_notify_pushed(engine: rawptr)
```

### `fixate_signal_eof`

Marks the input stream as exhausted and posts the semaphore. The engine will drain remaining buffered bytes then stop.

```
fixate_signal_eof(engine: rawptr)
```

### `fixate_next_rows` (hot path, `isTrivial`)

The primary row-fetch downcall. Annotated `Linker.Option.isTrivial()` in Scala — no GC safepoint transition on the JVM side.

Returns:
- `> 0`: number of rows written into `out_row_ptrs` / `out_row_sizes`.
- `0`: EOF reached, no more rows.
- `-1`: Parse error (FAILFAST mode triggered).
- `-2`: Stalled — Ring Buffer 1 is empty and EOF not yet signaled. Caller should call `fixate_wait_for_data` and retry.

```
fixate_next_rows(
    engine:       rawptr,
    max_rows:     i32,         // Maximum rows to return per call (e.g. 2048)
    out_row_ptrs: [^]uintptr,  // Output: array of UnsafeRow base addresses
    out_row_sizes:[^]i32       // Output: array of UnsafeRow byte sizes
) -> i32
```

### `fixate_wait_for_data`

Blocks on the internal semaphore until more data is pushed by Thread 1. Call this after `fixate_next_rows` returns `-2`.

```
fixate_wait_for_data(engine: rawptr)
```

### `fixate_wait_for_space`

Blocks until Ring Buffer 1 has write capacity available. Used internally by the background reader.

```
fixate_wait_for_space(engine: rawptr)
```

### `fixate_get_metrics`

Reads telemetry counters from the engine into a `MetricsStruct`.

```
fixate_get_metrics(engine: rawptr, out: ^MetricsStruct)

MetricsStruct :: struct {
    rb1_full_stalls_count:   i64,
    rb1_full_stalls_time_ns: i64,
    rb2_full_stalls_count:   i64,   // Currently always 0 (no Ring Buffer 2)
    rb2_full_stalls_time_ns: i64,   // Currently always 0
    rb2_empty_stalls_count:  i64,
    rb2_empty_stalls_time_ns:i64,
}
```

### `fixate_get_column_cycles`

Reads per-column CPU cycle counters (used for profiling) into a caller-allocated `u64` array of length `field_count`.

```
fixate_get_column_cycles(engine: rawptr, out_cycles: ^u64)
```

### `fixate_set_aggregates`

Configures aggregate-mode operation. Must be called after `fixate_initialize` and before the first `fixate_next_rows` call. When `agg_count > 0`, the engine accumulates aggregate state instead of emitting individual rows, and emits a single result row at EOF.

Currently not wired in `FixateScanBuilder`.

```
fixate_set_aggregates(
    engine:   rawptr,
    agg_count:i32,
    agg_defs: rawptr   // Pointer to array of FixateAggDef (16 bytes each)
)

FixateAggDef :: struct #packed {
    op:         u8,   // 0=COUNT_STAR, 1=SUM, 2=MIN, 3=MAX, 4=COUNT(col)
    type_code:  u8,   // Source column FieldType
    precision:  u8,   // Decimal precision
    scale:      u8,   // Decimal scale
    src_offset: u32,  // Byte offset of field in raw record
    src_length: u32,  // Byte length of field in raw record
    _padding:   u32,
}
```

---

## 3. Panama Layout Mapping

The Scala `Layouts` object defines Panama `StructLayout` instances that exactly match the Odin structures:

| Layout | Scala name | Size |
|---|---|---|
| `FieldDefinition` | `Layouts.FieldDefinitionLayout` | 64 bytes |
| `EngineConfig` | `Layouts.EngineConfigLayout` | 64 bytes |
| `OutputRowSlot` | `Layouts.OutputRowSlotLayout` | 16 bytes |
| `RingBuffer1Header` | `Layouts.RingBuffer1HeaderLayout` | 152 bytes (cache-line padded) |
| `RingBuffer2Header` | `Layouts.RingBuffer2HeaderLayout` | 64 bytes |
| `FilterDefinition` | `Layouts.FilterDefinitionLayout` | 40 bytes |

Note: The `FieldDefinitionLayout` is 64 bytes in the current Scala layout (it adds `true_value_ptr` and `true_value_len` fields for Boolean support, expanding beyond the 48 bytes described in older documentation).

---

## 4. Native Library Loading

`NativeLibLoader` (singleton object) handles platform resolution and loading at JVM startup:

1. Determines platform from `os.name` and `os.arch` system properties.
2. Looks up `/natives/<platformDir>/<libName>` as a resource stream from the JAR.
3. Extracts to a temp file and calls `System.load(path)`.
4. Builds a `SymbolLookup` from the temp file path.
5. Binds all exported symbols to `MethodHandle` objects via `Linker.nativeLinker().downcallHandle(...)`.

Supported platforms:

| Platform | Directory | Library file |
|---|---|---|
| Linux x86_64 | `linux_x64` | `libfixate_core.so` |
| Linux ARM64 | `linux_arm64` | `libfixate_core.so` |
| macOS x86_64 | `osx_x64` | `libfixate_core.dylib` |
| macOS ARM64 | `osx_arm64` | `libfixate_core.dylib` |
| Windows x64 | `windows_x64` | `fixate_core.dll` |
