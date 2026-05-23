# Fixate: C-ABI FFI Interface Reference

This document specifies the C-ABI interface exported by `libfixate_core.so` / `libfixate_core.dylib` / `fixate_core.dll` and consumed by the Scala connector via Java Project Panama downcall handles.

All symbols are exported with `@(export)` and declared `proc "c"` (standard C calling convention). The Scala side binds each symbol using `Linker.nativeLinker().downcallHandle(...)` inside `NativeLibLoader.scala`.

---

## 1. Shared Data Structures

### 1.1 FieldDefinition (64 bytes)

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
```

The recursive schema description passed from Scala during initialization. `FixateSchemaCompiler` builds a tree of these structs in the Panama Arena, walking the Spark `DataType` hierarchy recursively. The Scala `Layouts.FieldDefinitionLayout` Panama struct layout mirrors this exactly.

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
    6-7:   "_padding (2 bytes)"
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

### 1.3 FilterDefinition (40 bytes)

```mermaid
%%{init: {'theme':'dark'}}%%
packet-beta
    0-3:   "field_idx (i32) — index in pruned schema"
    4-4:   "type_code (u8) — 0=String 1=Int 2=Long"
    5-5:   "op (u8) — 0=EQ 1=LT 2=LTE 3=GT 4=GTE"
    6-7:   "_padding"
    8-11:  "val_int (i32) — integer filter value"
    12-15: "_padding"
    16-23: "val_long (i64) — long filter value"
    24-31: "val_str_ptr (^u8) — string filter bytes"
    32-35: "val_str_len (i32) — string byte count"
    36-39: "_padding"
```

### 1.4 FixateAggDef (16 bytes, #packed)

```mermaid
%%{init: {'theme':'dark'}}%%
packet-beta
    0-0:  "op (u8) — 0=COUNT★ 1=SUM 2=MIN 3=MAX 4=COUNT(col)"
    1-1:  "type_code (u8) — source column FieldType"
    2-2:  "precision (u8) — source decimal precision"
    3-3:  "scale (u8) — source decimal scale"
    4-7:  "src_offset (u32) — byte offset in raw record"
    8-11: "src_length (u32) — byte length in raw record"
    12-15:"_padding (u32)"
```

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
    pool_capacity:     i32,                 -- Unused (reserved)
    rb1_size:          int,                 -- Ring Buffer 1 size in bytes
    rb2_slots:         int,                 -- Output slot count (passed but not used as RB2)
    limit:             i32,                 -- Row limit (-1 = unlimited)
    filter_count:      i32,
    filters:           ^FilterDefinition    -- nil if filter_count == 0
) -> int
```

Memory accounted for (approximate): `EngineInstance`, `RingBuffer1Header + rb1_size`, `rb1_temp_buf (rb1_size)`, `local_buf (1 MB)`, `row_buffer (max_row_size + 64 KB)`, `batch_row_buffer (4 MB)`, `ParseSchedule`, `Filter definitions`, `Col cycles array`, `Trailer pool (if configured)`.

### `fixate_initialize`

Initializes the engine inside the caller-allocated arena. Returns an opaque pointer to the `EngineInstance` within the arena, which serves as the handle for all subsequent calls.

```
fixate_initialize(
    blueprint:         ^FieldDefinition,
    header_blueprint:  ^FieldDefinition,
    trailer_blueprint: ^FieldDefinition,
    config:            ^EngineConfig,
    pool_capacity:     i32,
    rb1_size:          int,
    rb2_slots:         int,
    delimiter:         u8,          -- Record delimiter byte (e.g. '\n')
    arena_ptr:         rawptr,      -- Pre-allocated arena pointer
    arena_size:        int,
    limit:             i32,
    filter_count:      i32,
    filters:           ^FilterDefinition
) -> rawptr                         -- Opaque engine handle (nil on failure)
```

Sets up Ring Buffer 1, the decompressor, the parse schedule, the batch row buffer, and (if `pre_touch_arena` is set) pre-faults every memory page in the arena.

### `fixate_destroy`

Tears down resources created inside the engine (specifically the zlib-ng decompressor stream via `inflateEnd`). Does not free the arena; the caller's Panama `Arena.close()` handles that.

```
fixate_destroy(engine: rawptr)
```

### `fixate_get_raw_buffer_address`

Returns the raw address of Ring Buffer 1 (header immediately followed by data). The Scala background reader maps this address to a `MemorySegment` and writes compressed bytes directly into the circular data region.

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
    rb2_full_stalls_count:    i64,  -- Always 0 (no Ring Buffer 2)
    rb2_full_stalls_time_ns:  i64,  -- Always 0
    rb2_empty_stalls_count:   i64,  -- Times Odin engine waited for RB1 data
    rb2_empty_stalls_time_ns: i64,  -- Total nanoseconds Odin engine waited
}
```

### `fixate_get_column_cycles`

Reads per-column CPU cycle profiling counters into a caller-allocated `u64` array of length `field_count`. Used for per-column parse-time profiling in `FixateTelemetryLogger`.

```
fixate_get_column_cycles(engine: rawptr, out_cycles: ^u64)
```

### `fixate_set_aggregates`

Configures aggregate-mode operation. Must be called after `fixate_initialize` and before the first `fixate_next_rows`. When `agg_count > 0`, the engine accumulates aggregate state for every DATA record instead of emitting individual rows. One partial-aggregate `UnsafeRow` is emitted at EOF.

```
fixate_set_aggregates(
    engine:    rawptr,
    agg_count: i32,
    agg_defs:  rawptr   -- pointer to array of FixateAggDef (16 bytes each, #packed)
)
```

---

## 3. Panama Layout Mapping

The Scala `Layouts` object defines Panama `StructLayout` instances that exactly mirror the Odin structs. Any mismatch causes silent memory corruption; the sizes listed below are enforced by compile-time `#assert` in the Odin source.

| Odin struct | Scala constant | Size |
|---|---|---|
| `FieldDefinition` | `Layouts.FieldDefinitionLayout` | 64 bytes |
| `EngineConfig` | `Layouts.EngineConfigLayout` | 64 bytes |
| `RingBuffer1Header` | `Layouts.RingBuffer1HeaderLayout` | 152 bytes |
| `RingBuffer2Header` | `Layouts.RingBuffer2HeaderLayout` | 64 bytes (legacy) |
| `FilterDefinition` | `Layouts.FilterDefinitionLayout` | 40 bytes |
| `FixateAggDef` | _(serialized inline in Java loop)_ | 16 bytes |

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

    classDef green fill:#243a21,stroke:#4e9a43,color:#e6e6e6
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
