package engine

import "core:mem"
import "core:sync"
import "base:runtime"

import bp "../blueprint"
import rb "../ring_buffer"
import zb "../zlib"
import sh "../search"

ParseMode :: enum u8 {
    FailFast = 0,
    Permissive = 1,
    DropMalformed = 2,
}

EncodingType :: enum u8 {
    Utf8 = 0,
    UsAscii = 1,
    Latin1 = 2,
}

RoundingMode :: enum u8 {
    HalfUp = 0,
    HalfEven = 1,
    Down = 2,
}

EngineConfig :: struct {
    mode:                  ParseMode,
    blank_as_null:         bool,
    zero_numerics_as_null: bool,
    encoding:              EncodingType,
    decimal_rounding_mode: RoundingMode,
    pre_touch_arena:       bool,
    _padding:              [2]u8,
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

// FixateAggDef is the 16-byte FFI struct passed by the Scala caller to describe
// one aggregate operation.  Fields are ordered to match the JVM memory layout
// documented in the Scala caller:
//   [0]  op:         u8   — 0=COUNT_STAR,1=SUM,2=MIN,3=MAX,4=COUNT(col)
//   [1]  type_code:  u8   — source column FieldType (blueprint.FieldType values)
//   [2]  precision:  u8   — decimal precision of the source column
//   [3]  scale:      u8   — decimal scale of the source column
//   [4]  src_offset: u32  — byte offset of the field within the raw record
//   [8]  src_length: u32  — byte length of the field within the raw record
//   [12] _padding:   u32  — reserved, must be zero
FixateAggDef :: struct #packed {
    op:         u8,
    type_code:  u8,
    precision:  u8,
    scale:      u8,
    src_offset: u32,
    src_length: u32,
    _padding:   u32,
}
#assert(size_of(FixateAggDef) == 16)

// MAX_AGGS bounds the number of pushed aggregates so their state can live inline
// in EngineInstance (part of the single arena allocation) — no post-init allocation.
MAX_AGGS :: 64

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
}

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
    rb1_data:           []u8,
    rb1_data_ptr:       rawptr,
    rb1_sem:            sync.Sema,
    rb1_space_sem:      sync.Sema,
    rb1_temp_buf:       []u8,
    
    local_buf:          []u8,
    local_read_offset:  int,
    local_write_offset: int,
    dec:                zb.Decompressor,
    dec_initialized:    bool,
    
    // True when record_length > 0 and every (nested) field's src_offset+src_length
    // fits within record_length. Lets the hot path skip per-field bounds checks,
    // since validate_record_bounds already guarantees len(record) == record_length.
    fixed_bounds_safe:  bool,

    max_row_size:       int,
    row_buffer:         []u8,
    batch_row_buffer:   []u8,
    last_row_size:      i32,
    row_ready:          bool,
    pending_read_idx:   int,
    null_bitset_size:   int,
    initial_var_offset: int,
    is_batching:        bool,
    batch_write_offset: int,
    
    empty_stalls_count:   i64,
    empty_stalls_time_ns: i64,
    col_parse_cycles:     []u64,
    
    pending_raw_pool:   [][]u8,
    pending_raw_lens:   []int,
    
    delimiter:          u8,
    eof_signaled:       bool,
    destroy_requested:  bool,
    error_flagged:      bool,
    
    lines_parsed:       int,
    pending_count:      int,
    
    limit:              i32,
    emitted_count:      i32,
    filter_count:       i32,
    filters:            []bp.FilterDefinition,
    char_search_fn:     sh.CharSearchProc,
    schedule:           bp.ParseSchedule,

    // Aggregate mode fields.  Populated by fixate_set_aggregates after initialize.
    agg_mode:           bool,
    agg_emitted:        bool,
    _agg_padding:       [6]u8,
    agg_count:          i32,
    // Inline, fixed-capacity: part of the one-shot arena allocation, no make() at runtime.
    agg_defs:           [MAX_AGGS]FixateAggDef,
    agg_states:         [MAX_AGGS]AggState,
}

MetricsStruct :: struct {
    rb1_full_stalls_count:   i64,
    rb1_full_stalls_time_ns: i64,
    rb2_full_stalls_count:   i64,
    rb2_full_stalls_time_ns: i64,
    rb2_empty_stalls_count:   i64,
    rb2_empty_stalls_time_ns: i64,
}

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
    
    engine.rb1_data = rb1_mem[size_of(rb.RingBuffer1Header):]
    engine.rb1_data_ptr = raw_data(engine.rb1_data)
    
    engine.rb1_temp_buf, _ = mem.alloc_bytes(rb1_size, 8, engine.allocator)
}

engine_row_buffer_init :: proc(engine: ^EngineInstance) {
    calculated := bp.calculate_max_row_size(engine.blueprint)
    engine.max_row_size = calculated + 65536
    engine.row_buffer, _ = mem.alloc_bytes(engine.max_row_size, 8, engine.allocator)
    engine.batch_row_buffer, _ = mem.alloc_bytes(4 * 1024 * 1024, 8, engine.allocator)
}

pre_touch_arena :: proc(arena_ptr: rawptr, arena_size: int) {
    page_size :: 4096
    p := transmute([^]u8)arena_ptr
    i := 0
    for i < arena_size {
        p[i] = p[i]
        i += page_size
    }
}
