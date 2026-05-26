package engine

import "core:mem"
import "core:sync"
import "base:runtime"

import bp "../blueprint"
import rb "../ring_buffer"
import zb "../zlib"
import sh "../search"

// ParseMode controls how malformed records are handled. Values match the FFI mode byte
// set by the Scala caller (FAILFAST/PERMISSIVE/DROPMALFORMED).
ParseMode :: enum u8 {
    FailFast = 0,
    Permissive = 1,
    DropMalformed = 2,
}

// EncodingType selects how raw string bytes are interpreted/transcoded. Values match the
// FFI encoding byte; Latin1 triggers Latin1->UTF-8 transcoding in the string writers.
EncodingType :: enum u8 {
    Utf8 = 0,
    UsAscii = 1,
    Latin1 = 2,
}

// RoundingMode selects decimal rounding behavior. Values match the FFI rounding byte and
// the rounding_mode codes consumed by the decimal parser.
RoundingMode :: enum u8 {
    HalfUp = 0,
    HalfEven = 1,
    Down = 2,
}

// EngineConfig is the FFI configuration struct populated by the Scala caller (see the
// Scala EngineConfigLayout). It carries parse mode, null handling, encoding, rounding,
// compression, record framing (delimited vs fixed-width), and header/trailer/record-type
// indicators. Its field order and offsets must match the JVM layout exactly.
EngineConfig :: struct {
    mode:                  ParseMode,
    blank_as_null:         bool,
    zero_numerics_as_null: bool,
    encoding:              EncodingType,
    decimal_rounding_mode: RoundingMode,
    pre_touch_arena:       bool,
    // When true the input stream is gzip/zlib and must be inflated; when false
    // (the default) the input is read as plaintext and copied through verbatim.
    compressed:            bool,
    _padding:              [1]u8,
    null_guard:            [^]u8,
    null_guard_len:        int,
    corrupt_field_idx:     i32,
    record_length:         int,
    skip_header_lines:     i32,
    skip_trailer_lines:    i32,
    header_field_idx:      i32,
    trailer_field_idx:     i32,
    record_type_col_idx:   i32,
    header_indicator:      u8,
    trailer_indicator:     u8,
    data_indicator:        u8,
}

// FIX-010: compile-time layout guards so a cross-ABI drift vs the Scala
// EngineConfigLayout fails the build (mirrors the FixateAggDef assertions).
#assert(size_of(EngineConfig) == 64)
#assert(offset_of(EngineConfig, compressed) == 6)

// FixateAggDef is the 48-byte FFI struct passed by the Scala caller to describe
// one aggregate operation.  Fields are ordered to match the JVM memory layout
// documented in the Scala caller:
//   [0]  op:             u8    — 0=COUNT_STAR,1=SUM,2=MIN,3=MAX,4=COUNT(col)
//   [1]  type_code:      u8    — source column FieldType (blueprint.FieldType values)
//   [2]  precision:      u8    — decimal precision of the source column
//   [3]  scale:          u8    — decimal scale of the source column
//   [4]  src_offset:     u32   — byte offset of the field within the raw record
//   [8]  src_length:     u32   — byte length of the field within the raw record
//   [12] null_value_len: u32   — length of the per-column null sentinel (0 = none)
//   [16] null_value_ptr: [^]u8 — pointer to the per-column null sentinel bytes
//   [24] format_len:     u32   — length of the Date/Timestamp parse format (0 = none)
//   [32] format_ptr:     [^]u8 — pointer to the Date/Timestamp parse format bytes
//   [40] _padding:       u64   — reserved, must be zero
// The sentinel, zero-as-null, and Date/Timestamp format handling mirror the full-parse
// path so a pushed COUNT/SUM/MIN/MAX produces the same value Spark would over the rows.
FixateAggDef :: struct #packed {
    op:             u8,
    type_code:      u8,
    precision:      u8,
    scale:          u8,
    src_offset:     u32,
    src_length:     u32,
    null_value_len: u32,
    null_value_ptr: [^]u8,
    format_len:     u32,
    _pad0:          u32,
    format_ptr:     [^]u8,
    _padding:       u64,
}
#assert(size_of(FixateAggDef) == 48)
#assert(offset_of(FixateAggDef, format_ptr) == 32)

// MAX_AGGS bounds the number of pushed aggregates so their state can live inline
// in EngineInstance (part of the single arena allocation) — no post-init allocation.
MAX_AGGS :: 64

// MAX_PREDICATE_NODES bounds the V2 predicate-tree node array so it fits the arena reserve
// computed in fixate_get_required_memory_size. The Scala compiler declines larger trees (Spark
// evaluates them post-scan), so this is a safety clamp, not a hard query limit.
MAX_PREDICATE_NODES :: 1024

// AggState holds the running accumulator for a single aggregate definition.
AggState :: struct {
    // Integer accumulator for integral types (Byte/Short/Int/Long/Date/Timestamp)
    // and for COUNT_STAR / COUNT(col).
    acc_i64:  i64,
    // Decimal accumulator (i128 unscaled value).
    acc_i128: i128,
    // Float/double accumulator.
    acc_f64:  f64,
    // True once a non-null value has been seen (governs null output for SUM/MIN/MAX).
    seen:     bool,
    // True once an i128 SUM addition overflowed; the aggregate then emits NULL
    // (Spark returns NULL on decimal SUM overflow rather than wrapping silently).
    overflowed: bool,
}

// Kernel proc types. The concrete implementation (scalar or SIMD/SWAR) is resolved ONCE
// at engine init and stored in Dispatch, so the per-field hot loops invoke the chosen proc
// directly — no per-call CPU-feature query or type-keyed re-selection.
ParseLongProc    :: #type proc(s: []u8) -> (val: i64, ok: bool)
ParseF64Proc     :: #type proc(s: []u8) -> (val: f64, ok: bool)
ParseDecimalProc :: #type proc(s: []u8, precision: int, scale: int, rounding_mode: int) -> (val: i128, ok: bool)

// Dispatch bundles the byte-scan and numeric-parse kernels chosen for the host CPU at
// init. One struct, populated once (see fixate_initialize); the parse hot loops call
// through it (e.g. eng.dispatch.parse_long(...)) so a faster kernel can be slotted in
// behind the pointer without touching the loops.
Dispatch :: struct {
    char_search:   sh.CharSearchProc,
    parse_long:    ParseLongProc,
    parse_f64:     ParseF64Proc,
    parse_decimal: ParseDecimalProc,
}

// EngineInstance is the single, arena-backed state object for one parsing engine. It is
// allocated (along with all its buffers and inline aggregate state) from one bump arena
// in fixate_initialize and lives for the engine's lifetime. It owns the compiled
// blueprint/schedule, the input ring buffer (RB1) and its decode buffer, the output row
// buffer(s), the zlib decompressor, pushed filters, profiling counters, and aggregate
// mode state. The opaque pointer returned across the FFI boundary points at this struct.
EngineInstance :: struct {
    allocator:          mem.Allocator,
    arena:              mem.Arena,
    blueprint:          ^bp.FieldDefinition,
    header_blueprint:   ^bp.FieldDefinition,
    has_header_bp:      bool,
    trailer_blueprint:  ^bp.FieldDefinition,
    has_trailer_bp:     bool,
    config:             EngineConfig,
    
    null_guard_slice:   []u8,
    
    rb1_header:         ^rb.RingBuffer1Header,
    rb1_data_ptr:       rawptr,
    rb1_sem:            sync.Sema,
    rb1_space_sem:      sync.Sema,

    local_buf:          []u8,
    local_read_offset:  int,
    local_write_offset: int,
    dec:                zb.Decompressor,
    dec_initialized:    bool,
    
    // True when record_length > 0 and every (nested) field's src_offset+src_length
    // fits within record_length. Lets the hot path skip per-field bounds checks,
    // since validate_record_bounds already guarantees len(record) == record_length.
    fixed_bounds_safe:  bool,

    // Hoisted upper bound on the record length required for every scalar top-level field to
    // fit (max over top-level non-Struct/Array instructions of src_offset+src_length). In the
    // delimited per-record bounds check, len(record) >= max_required_len is a single-compare
    // fast accept that proves every scalar field is in-bounds, so the full per-field validate
    // loop runs only for short records (preserving malformed-routing semantics byte-for-byte).
    max_required_len:   int,

    // Hoisted record-level constants, computed once at init so the per-field/per-record
    // hot loops skip work that can never fire for this schema/config:
    //   has_null_rules:       true when a global null rule exists (blank_as_null or a
    //                         null_guard sentinel). When false is_field_null is a no-op
    //                         and the call is skipped entirely.
    //   is_plain_data_stream: true when no record-type column and no header/trailer
    //                         framing is configured, so every record is Data and
    //                         determine_record_type need not be re-derived per record.
    //   has_special_cols:     true when any of the corrupt/header/trailer column indices
    //                         is configured (>= 0); lets parse_normal_fields skip three
    //                         per-field index comparisons when none are set.
    //   has_per_col_sentinels: true when any column carries a per-column null sentinel
    //                         (null_value_len > 0). When false the per-field path skips the
    //                         per-instruction sentinel flag read entirely.
    has_null_rules:     bool,
    is_plain_data_stream: bool,
    has_special_cols:   bool,
    has_per_col_sentinels: bool,

    max_row_size:       int,
    row_buffer:         []u8,
    batch_row_buffer:   []u8,
    // Worst-case raw byte length the _corrupt_record column may store, computed once at init
    // from the KNOWN record length (config.record_length for fixed-width, else the hoisted
    // max field extent max_required_len, plus headroom). The corrupt-record write is capped to
    // this so the emitted row is provably <= max_row_size, which (with calculate_max_row_size
    // already bounding every other field) makes the row-buffer grow path unreachable and keeps
    // the steady-state parser allocation-free. Zero when no corrupt column is configured.
    max_corrupt_raw:    int,
    last_row_size:      i32,
    row_ready:          bool,
    pending_read_idx:   int,
    null_bitset_size:   int,
    initial_var_offset: int,
    is_batching:        bool,
    batch_write_offset: int,
    
    // Runtime optimization capabilities, populated once at init (engine_capabilities_init).
    caps:                 EngineCapabilities,

    empty_stalls_count:   i64,
    empty_stalls_time_ns: i64,
    // Running total of uncompressed (decompressed, or verbatim for plaintext) bytes the
    // consumer has produced into local_buf. A single i64 add per inflate/copy step — cheap
    // — surfaced per task via fixate_get_metrics as the uncompressed_bytes_read metric.
    uncompressed_bytes:   i64,
    col_parse_cycles:     []u64,
    
    pending_raw_pool:   [][]u8,
    pending_raw_lens:   []int,
    
    delimiter:          u8,
    eof_signaled:       bool,
    destroy_requested:  bool,
    error_flagged:      bool,
    // E2/BUG-004: set when a delimited record exceeds the decode buffer (no delimiter
    // found after compaction). Under DROPMALFORMED/PERMISSIVE the oversize record is
    // accounted for once and its remaining bytes are discarded up to (and including) the
    // next delimiter, after which normal parsing resumes. FAILFAST still errors.
    draining_oversize:  bool,
    
    lines_parsed:       int,
    pending_count:      int,
    
    limit:              i32,
    emitted_count:      i32,
    filter_count:       i32,
    filters:            []bp.FilterDefinition,
    // Optional predicate TREE composing filters[] with AND/OR/NOT (V2 Predicate pushdown).
    // When node_count == 0 the engine ANDs all filters[] (legacy / pure-conjunction parity);
    // otherwise it evaluates the tree from the root at nodes[node_count-1]. Populated post-init
    // by fixate_set_predicate_nodes (copied into the arena, no hot-path allocation).
    node_count:         i32,
    nodes:              []bp.FilterNode,
    // Pushed TABLESAMPLE (Proposal 01). Approximate, deterministic, seed-respecting Bernoulli:
    // a non-selected data row SKIPS the field parse (the expensive part) entirely. sample_active
    // is set only for a fraction in (0,1); a row is kept when splitmix64(seed+ordinal) <
    // sample_threshold. Set post-init via fixate_set_sample.
    sample_active:      bool,
    sample_seed:        u64,
    sample_threshold:   u64,
    sample_ordinal:     u64,
    // Partition short-circuit (Proposal 04): the user declared a column constant per file, and
    // every pushed predicate is on that column. The first data record's partition value decides
    // the whole file — if it fails the pushed filters, the engine aborts the file (skips parsing
    // the rest) instead of evaluating every row. partition_checked guards the once-per-file probe.
    partition_short_circuit: bool,
    partition_checked:       bool,
    dispatch:           Dispatch,
    schedule:           bp.ParseSchedule,
    // The record currently being parsed. Set once per record in parse_normal_fields so the
    // hot per-field parser reads it via eng instead of receiving (and re-spilling) a 16-byte
    // slice argument on every field call.
    cur_record:         []u8,

    // Aggregate mode fields.  Populated by fixate_set_aggregates after initialize.
    agg_mode:           bool,
    agg_emitted:        bool,
    _agg_padding:       [6]u8,
    agg_count:          i32,
    // Inline, fixed-capacity: part of the one-shot arena allocation, no make() at runtime.
    agg_defs:           [MAX_AGGS]FixateAggDef,
    agg_states:         [MAX_AGGS]AggState,
}

// EngineCapabilities reports the runtime optimization tier the engine resolved for this host so
// the JVM client can log the optimization level actually in effect at runtime: the SIMD level
// backing the hot delimiter scan, the build profile, the active compression path, and the CPU
// feature bits. Populated once at init (lives inline in EngineInstance, i.e. in the arena) and
// surfaced via fixate_get_capabilities. Fixed layout — must match the Scala
// EngineCapabilitiesLayout (and CAPABILITIES_ABI_VERSION).
EngineCapabilities :: struct {
    abi_version:     u32,    // CAPABILITIES_ABI_VERSION; bump on any layout/semantics change
    arch:            u8,     // 0 = amd64, 1 = arm64, 2 = other
    simd_tier:       u8,     // search.SimdTier (0 scalar, 1 simd128, 2 avx2, 3 avx512)
    compressed:      u8,     // 1 when this engine inflates gzip/zlib input
    optimized_build: u8,     // 1 for the optimized release build, 0 for a -debug build
    cpu_features:    u64,    // packed CPU feature bits (see CPU_FEAT_* in main.odin)
    simd_name:       [16]u8, // resolved SIMD kernel label (e.g. "avx512"), null-padded
    arch_name:       [16]u8, // CPU architecture label (e.g. "amd64"), null-padded
}
#assert(size_of(EngineCapabilities) == 48)

// CAPABILITIES_ABI_VERSION is written into EngineCapabilities.abi_version; the Scala reader
// checks it so a struct/semantics drift surfaces as a clear mismatch rather than garbage.
CAPABILITIES_ABI_VERSION :: 1

// MetricsStruct is the FFI output struct filled by fixate_get_metrics with stall counters
// reported back to the Scala telemetry logger: RB1 full stalls and the parser input-wait
// (empty) stalls.
MetricsStruct :: struct {
    rb1_full_stalls_count:   i64,
    rb1_full_stalls_time_ns: i64,
    empty_stalls_count:      i64,
    empty_stalls_time_ns:    i64,
    uncompressed_bytes:      i64,
}

// Stores the caller-provided blueprints on the engine and compiles the main blueprint
// into the flat ParseSchedule. The optional header/trailer blueprints are recorded with
// their has_*_bp presence flags.
//
// Parameters:
//   engine: The engine being initialized.
//   blueprint: The top-level data-record schema (compiled into the schedule).
//   header_blueprint: Optional header-record schema (nil if absent).
//   trailer_blueprint: Optional trailer-record schema (nil if absent).
//
// Allocator behavior:
//   Allocates the flat parse schedule via the engine allocator (build_parse_schedule).
engine_blueprint_init :: proc(
    engine: ^EngineInstance,
    blueprint: ^bp.FieldDefinition,
    header_blueprint: ^bp.FieldDefinition,
    trailer_blueprint: ^bp.FieldDefinition,
) {
    engine.blueprint = blueprint
    
    sched, ok := bp.build_parse_schedule(blueprint, engine.allocator)
    if ok {
        engine.schedule = sched
    }
    
    if header_blueprint != nil {
        engine.header_blueprint = header_blueprint
        engine.has_header_bp = true
    } else {
        engine.has_header_bp = false
    }
    
    if trailer_blueprint != nil {
        engine.trailer_blueprint = trailer_blueprint
        engine.has_trailer_bp = true
    } else {
        engine.has_trailer_bp = false
    }
}

// Copies the caller's EngineConfig into the engine. When a null_guard sentinel is present,
// it is deep-copied into an engine-owned slice and config.null_guard is repointed at it so
// the engine does not retain a pointer into caller memory.
//
// Parameters:
//   engine: The engine being initialized.
//   config: The caller-provided configuration (copied by value).
//
// Allocator behavior:
//   Allocates an engine-owned copy of the null_guard bytes via the engine allocator
//   when null_guard_len > 0; otherwise does not allocate.
engine_config_init :: proc(engine: ^EngineInstance, config: ^EngineConfig) {
    engine.config = config^
    if config.null_guard_len > 0 {
        engine.null_guard_slice = make([]u8, config.null_guard_len, engine.allocator)
        mem.copy(raw_data(engine.null_guard_slice), config.null_guard, config.null_guard_len)
        engine.config.null_guard = transmute([^]u8)raw_data(engine.null_guard_slice)
    }
}

// engine_queues_init initializes Ring Buffer 1 header, data arrays, and the wrap-around contiguous temp buffer.
// Allocates memory on the engine's allocator.
engine_queues_init :: proc(engine: ^EngineInstance, rb1_size: int) {
    rb1_total_size := size_of(rb.RingBuffer1Header) + rb1_size
    rb1_mem, _ := mem.alloc_bytes(rb1_total_size, 8, engine.allocator)
    engine.rb1_header = transmute(^rb.RingBuffer1Header)raw_data(rb1_mem)
    engine.rb1_header.capacity = i64(rb1_size)
    engine.rb1_header.write_ptr = 0
    engine.rb1_header.read_ptr = 0
    engine.rb1_header.eof = 0
    engine.rb1_header.full_stalls_count = 0
    engine.rb1_header.full_stalls_time_ns = 0
    
    engine.rb1_data_ptr = raw_data(rb1_mem[size_of(rb.RingBuffer1Header):])
}

// Allocates the output buffers: the single-row row_buffer (max row size plus 64 KiB
// slack, used by fixate_next_row and as the resize target for variable-width writers)
// and the 4 MiB batch_row_buffer used by fixate_next_rows.
//
// Parameters:
//   engine: The engine being initialized (blueprint must already be set).
//
// Allocator behavior:
//   Allocates row_buffer and batch_row_buffer via the engine allocator.
engine_row_buffer_init :: proc(engine: ^EngineInstance) {
    calculated := bp.calculate_max_row_size(engine.blueprint)
    // Reserve the _corrupt_record column's worst case from the KNOWN record length so every
    // emitted row is provably <= max_row_size (calculate_max_row_size already bounds the rest).
    // This makes the row-buffer grow path in row_writer_ensure_capacity unreachable, keeping the
    // steady-state parser allocation-free under the panic allocator. Must match the reservation
    // in fixate_get_required_memory_size, or fixate_initialize would over-run the caller arena.
    corrupt_reserve, corrupt_raw := bp.calculate_corrupt_reserve(
        engine.blueprint, int(engine.config.record_length), engine.config.corrupt_field_idx)
    engine.max_corrupt_raw = corrupt_raw
    engine.max_row_size = calculated + corrupt_reserve + 65536
    engine.row_buffer, _ = mem.alloc_bytes(engine.max_row_size, 8, engine.allocator)
    engine.batch_row_buffer, _ = mem.alloc_bytes(4 * 1024 * 1024, 8, engine.allocator)
}

// Touches one byte per page across the arena to fault in (commit) every page up front,
// avoiding minor page faults on the hot path. Each byte is written back unchanged.
//
// Parameters:
//   arena_ptr: Base pointer of the arena region.
//   arena_size: Size of the arena region in bytes.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory; it only reads/writes existing pages.
pre_touch_arena :: proc(arena_ptr: rawptr, arena_size: int) {
    page_size :: 4096
    p := transmute([^]u8)arena_ptr
    i := 0
    for i < arena_size {
        p[i] = p[i]
        i += page_size
    }
}
