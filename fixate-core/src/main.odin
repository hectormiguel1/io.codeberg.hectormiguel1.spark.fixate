package fixate

import "base:runtime"
import "core:mem"
import "core:sync"
import "core:time"

import bp "./blueprint"
import rb "./ring_buffer"
import zb "./zlib"
import sh "./search"
import dec "./decimal"
import eng "./engine"
import wr "./writer"
import ps "./parser"
import ag "./aggregate"

@(export)
fixate_get_required_memory_size :: proc "c" (
    blueprint: ^bp.FieldDefinition,
    header_blueprint: ^bp.FieldDefinition,
    trailer_blueprint: ^bp.FieldDefinition,
    config: ^eng.EngineConfig,
    pool_capacity: i32,
    rb1_size: int,
    rb2_slots: int,
    limit: i32,
    filter_count: i32,
    filters: ^bp.FilterDefinition,
) -> int {
    context = runtime.default_context()
    total_size := 0
    total_size += size_of(eng.EngineInstance) + 64
    
    if config != nil && config.null_guard_len > 0 {
        total_size += int(config.null_guard_len) + 64
    }
    total_size += size_of(rb.RingBuffer1Header) + rb1_size + 64
    total_size += rb1_size + 64 // For rb1_temp_buf
    
    max_row_size := bp.calculate_max_row_size(blueprint) + 65536
    total_size += max_row_size + 64
    
    // Add space for batch row buffer (4 MB) and parse schedule instructions
    total_size += 4 * 1024 * 1024 + 64
    total_size += int(blueprint.field_count * 4) * size_of(bp.ParseInstruction) + 65536
    
    if config != nil {
        T := int(config.skip_trailer_lines)
        if T > 0 {
            total_size += T * size_of([]u8) + 64
            total_size += T * size_of(int) + 64
            total_size += T * (65536 + 64)
        }
    }
    total_size += 1024 * 1024 + 64
    total_size += 128 * 1024
    if filter_count > 0 {
        total_size += int(filter_count) * size_of(bp.FilterDefinition) + 16384
    }
    total_size += int(blueprint.field_count) * size_of(u64) + 64
    // zlib-ng inflate state + 32KB window now allocate from the arena (custom zalloc).
    total_size += 256 * 1024
    return total_size
}

init_filters :: proc(engine_inst: ^eng.EngineInstance, filter_count: i32, filters: ^bp.FilterDefinition) {
    if filter_count > 0 && filters != nil {
        engine_inst.filter_count = filter_count
        engine_inst.filters = make([]bp.FilterDefinition, filter_count, engine_inst.allocator)
        for i in 0..<filter_count {
            src := &(([^]bp.FilterDefinition)(filters))[i]
            dst := &engine_inst.filters[i]
            dst^ = src^
            if src.val_str_len > 0 && src.val_str_ptr != nil {
                str_mem := make([]u8, src.val_str_len, engine_inst.allocator)
                mem.copy(raw_data(str_mem), src.val_str_ptr, int(src.val_str_len))
                dst.val_str_ptr = transmute([^]u8)raw_data(str_mem)
            } else {
                dst.val_str_ptr = nil
            }
        }
    } else {
        engine_inst.filter_count = 0
        engine_inst.filters = nil
    }
}

init_trailer_pool :: proc(engine_inst: ^eng.EngineInstance) {
    T := int(engine_inst.config.skip_trailer_lines)
    if T > 0 {
        engine_inst.pending_raw_pool = make([][]u8, T, engine_inst.allocator)
        engine_inst.pending_raw_lens = make([]int, T, engine_inst.allocator)
        for i in 0..<T {
            engine_inst.pending_raw_pool[i], _ = mem.alloc_bytes(65536, 8, engine_inst.allocator)
        }
    }
}

// compute_fixed_bounds_safe returns true when, in fixed-width mode, every field in the
// flat schedule is statically contained within record_length. When true, the per-record
// and per-field bounds checks are redundant (len(record) == record_length is enforced
// by validate_record_bounds) and can be skipped on the hot path.
compute_fixed_bounds_safe :: proc(engine_inst: ^eng.EngineInstance) -> bool {
    if engine_inst.config.record_length <= 0 do return false
    insts := engine_inst.schedule.instructions
    if len(insts) == 0 do return false
    rl := u32(engine_inst.config.record_length)
    for &inst in insts {
        if inst.type_code == .Struct || inst.type_code == .Array {
            if inst.src_offset > rl do return false
        } else {
            if inst.src_offset + inst.src_length > rl do return false
        }
    }
    return true
}

init_buffers_and_dec :: proc(engine_inst: ^eng.EngineInstance, blueprint: ^bp.FieldDefinition) {
    engine_inst.null_bitset_size = int((blueprint.field_count + 63) / 64) * 8
    engine_inst.initial_var_offset = engine_inst.null_bitset_size + int(blueprint.field_count) * 8
    engine_inst.fixed_bounds_safe = compute_fixed_bounds_safe(engine_inst)
    
    engine_inst.local_buf = make([]u8, 1024 * 1024, engine_inst.allocator)
    engine_inst.col_parse_cycles = make([]u64, blueprint.field_count, engine_inst.allocator)
    engine_inst.local_read_offset = 0
    engine_inst.local_write_offset = 0
    engine_inst.pending_read_idx = 0
    engine_inst.row_ready = false
    engine_inst.last_row_size = 0
    engine_inst.empty_stalls_count = 0
    engine_inst.empty_stalls_time_ns = 0
    engine_inst.char_search_fn = sh.char_search_select()
    
    if zb.decompressor_init(&engine_inst.dec, 47, &engine_inst.arena) {
        engine_inst.dec_initialized = true
    } else {
        engine_inst.error_flagged = true
    }
}

@(export)
fixate_initialize :: proc "c" (
    blueprint: ^bp.FieldDefinition,
    header_blueprint: ^bp.FieldDefinition,
    trailer_blueprint: ^bp.FieldDefinition,
    config: ^eng.EngineConfig,
    pool_capacity: i32,
    rb1_size: int,
    rb2_slots: int,
    delimiter: u8,
    arena_ptr: rawptr,
    arena_size: int,
    limit: i32,
    filter_count: i32,
    filters: ^bp.FilterDefinition,
) -> rawptr {
    context = runtime.default_context()
    temp_arena: mem.Arena
    mem.arena_init(&temp_arena, ([^]u8)(arena_ptr)[:arena_size])
    allocator := mem.arena_allocator(&temp_arena)
    
    engine_inst, err := new(eng.EngineInstance, allocator)
    if err != nil || engine_inst == nil do return nil

    // Move the arena into the engine and re-derive the allocator from the engine-owned
    // copy, so a SINGLE live arena backs every allocation for the engine's lifetime.
    // (Previously engine_inst.allocator pointed at the stack-local temp_arena, which is
    // dead after this proc returns — using it later reads reclaimed stack and writes to
    // a wild pointer.) temp_arena is not referenced after this point.
    engine_inst.arena = temp_arena
    engine_inst.allocator = mem.arena_allocator(&engine_inst.arena)
    context.allocator = engine_inst.allocator

    eng.engine_blueprint_init(engine_inst, blueprint, header_blueprint, trailer_blueprint)
    eng.engine_config_init(engine_inst, config)

    engine_inst.delimiter = delimiter
    engine_inst.eof_signaled = false
    engine_inst.destroy_requested = false
    engine_inst.error_flagged = false
    engine_inst.lines_parsed = 0
    engine_inst.pending_count = 0
    engine_inst.limit = limit
    engine_inst.emitted_count = 0

    init_filters(engine_inst, filter_count, filters)
    init_trailer_pool(engine_inst)
    eng.engine_queues_init(engine_inst, rb1_size)
    eng.engine_row_buffer_init(engine_inst)
    init_buffers_and_dec(engine_inst, blueprint)

    if engine_inst.config.pre_touch_arena {
        eng.pre_touch_arena(arena_ptr, arena_size)
    }

    return engine_inst
}

@(export)
fixate_destroy :: proc "c" (engine_ptr: rawptr) {
    if engine_ptr == nil do return
    context = runtime.default_context()
    engine_inst := transmute(^eng.EngineInstance)engine_ptr
    if engine_inst.dec_initialized {
        zb.decompressor_destroy(&engine_inst.dec)
    }
}

@(export)
fixate_get_raw_buffer_address :: proc "c" (engine_ptr: rawptr) -> uintptr {
    context = runtime.default_context()
    engine_inst := transmute(^eng.EngineInstance)engine_ptr
    if engine_inst != nil {
        return uintptr(engine_inst.rb1_header)
    }
    return 0
}

@(export)
fixate_notify_pushed :: proc "c" (engine_ptr: rawptr) {
    context = runtime.default_context()
    engine_inst := transmute(^eng.EngineInstance)engine_ptr
    if engine_inst != nil {
        sync.sema_post(&engine_inst.rb1_sem)
    }
}

@(export)
fixate_signal_eof :: proc "c" (engine_ptr: rawptr) {
    context = runtime.default_context()
    engine_inst := transmute(^eng.EngineInstance)engine_ptr
    if engine_inst != nil {
        engine_inst.eof_signaled = true
        sync.sema_post(&engine_inst.rb1_sem)
    }
}

@(export)
fixate_get_output_buffer_address :: proc "c" (engine_ptr: rawptr) -> uintptr {
    context = runtime.default_context()
    engine_inst := transmute(^eng.EngineInstance)engine_ptr
    if engine_inst != nil {
        return uintptr(raw_data(engine_inst.row_buffer))
    }
    return 0
}

handle_zero_unread :: proc(engine_inst: ^eng.EngineInstance) -> bool {
    if engine_inst.eof_signaled {
        return handle_eof_and_skip_lines(engine_inst)
    }
    start_time := time.now()
    engine_inst.empty_stalls_count += 1
    sync.sema_wait(&engine_inst.rb1_sem)
    duration := time.since(start_time)
    engine_inst.empty_stalls_time_ns += i64(duration)
    return true
}

handle_eof_and_skip_lines :: proc(engine_inst: ^eng.EngineInstance) -> bool {
    if engine_inst.local_write_offset > engine_inst.local_read_offset {
        if ps.parse_next_record(engine_inst) do return true
        ps.io_thread_handle_eof(engine_inst, engine_inst.local_buf[:], engine_inst.local_read_offset, engine_inst.local_write_offset)
        engine_inst.local_read_offset = 0
        engine_inst.local_write_offset = 0
        if engine_inst.row_ready do return false
    }
    T := int(engine_inst.config.skip_trailer_lines)
    if T > 0 && engine_inst.pending_read_idx < engine_inst.pending_count {
        if engine_inst.config.trailer_field_idx >= 0 {
            idx := engine_inst.pending_read_idx
            record := engine_inst.pending_raw_pool[idx][:engine_inst.pending_raw_lens[idx]]
            wr.write_trailer_row(engine_inst, record)
        }
        engine_inst.pending_read_idx += 1
        return !engine_inst.row_ready
    }
    // In aggregate mode, emit the one partial result row at EOF.
    if engine_inst.agg_mode && !engine_inst.agg_emitted {
        ag.agg_emit_partial(engine_inst)
        return false  // row_ready is now true; caller will see it
    }
    return false
}

fixate_next_row_loop_step :: proc(engine_inst: ^eng.EngineInstance) -> bool {
    if engine_inst.destroy_requested do return false
    if ps.parse_next_record(engine_inst) do return true
    
    unread := rb.rb1_unread_data(engine_inst.rb1_header)
    if unread == 0 {
        if engine_inst.is_batching && !engine_inst.eof_signaled {
            return false
        }
        return handle_zero_unread(engine_inst)
    }
    
    if !ps.io_thread_ensure_buffer_space(engine_inst, engine_inst.local_buf[:], &engine_inst.local_read_offset, &engine_inst.local_write_offset) {
        return false
    }
    if !ps.io_thread_decompress_chunk(engine_inst, &engine_inst.dec, engine_inst.local_buf[:], &engine_inst.local_write_offset) {
        return false
    }
    return !engine_inst.error_flagged
}

@(export)
fixate_next_row :: proc "c" (engine_ptr: rawptr, out_size: ^i32) -> rawptr {
    context = runtime.default_context()
    engine_inst := transmute(^eng.EngineInstance)engine_ptr
    if engine_inst == nil || engine_inst.error_flagged {
        if out_size != nil do out_size^ = -1
        return nil
    }
    context.allocator = engine_inst.allocator
    engine_inst.row_ready = false
    
    for !engine_inst.row_ready {
        if !fixate_next_row_loop_step(engine_inst) do break
    }
    
    if engine_inst.error_flagged {
        if out_size != nil do out_size^ = -1
        return nil
    }
    if engine_inst.row_ready {
        if out_size != nil do out_size^ = engine_inst.last_row_size
        return raw_data(engine_inst.row_buffer)
    }
    if out_size != nil do out_size^ = 0
    return nil
}

@(export)
fixate_next_rows :: proc "c" (
    engine_ptr: rawptr,
    max_rows: i32,
    out_row_ptrs: [^]uintptr,
    out_row_sizes: [^]i32,
) -> i32 {
    context = runtime.default_context()
    engine_inst := transmute(^eng.EngineInstance)engine_ptr
    if engine_inst == nil || engine_inst.error_flagged {
        return -1
    }
    context.allocator = engine_inst.allocator
    
    engine_inst.is_batching = true
    engine_inst.batch_write_offset = 0
    
    rows_parsed: i32 = 0
    
    for rows_parsed < max_rows {
        if len(engine_inst.batch_row_buffer) - engine_inst.batch_write_offset < engine_inst.max_row_size {
            break
        }
        
        engine_inst.row_ready = false
        for !engine_inst.row_ready {
            if !fixate_next_row_loop_step(engine_inst) do break
        }
        
        if engine_inst.error_flagged {
            engine_inst.is_batching = false
            return -1
        }
        
        if engine_inst.row_ready {
            row_size := engine_inst.last_row_size
            out_row_ptrs[rows_parsed] = uintptr(raw_data(engine_inst.batch_row_buffer)) + uintptr(engine_inst.batch_write_offset)
            out_row_sizes[rows_parsed] = row_size
            
            rows_parsed += 1
            engine_inst.batch_write_offset += (int(row_size) + 7) & ~int(7)
        } else {
            // EOF or stalled. If stalled and rows_parsed is 0, return -2 to wait.
            if rows_parsed == 0 && !engine_inst.eof_signaled {
                engine_inst.is_batching = false
                return -2
            }
            break
        }
    }
    
    engine_inst.is_batching = false
    return rows_parsed
}

@(export)
fixate_get_metrics :: proc "c" (engine_ptr: rawptr, out: ^eng.MetricsStruct) {
    context = runtime.default_context()
    engine_inst := transmute(^eng.EngineInstance)engine_ptr
    if engine_inst != nil && out != nil {
        out.rb1_full_stalls_count = engine_inst.rb1_header.full_stalls_count
        out.rb1_full_stalls_time_ns = engine_inst.rb1_header.full_stalls_time_ns
        out.rb2_full_stalls_count = 0
        out.rb2_full_stalls_time_ns = 0
        out.rb2_empty_stalls_count = engine_inst.empty_stalls_count
        out.rb2_empty_stalls_time_ns = engine_inst.empty_stalls_time_ns
    }
}

@(export)
fixate_get_column_cycles :: proc "c" (engine_ptr: rawptr, out_cycles: ^u64) {
    context = runtime.default_context()
    engine_inst := transmute(^eng.EngineInstance)engine_ptr
    if engine_inst != nil && out_cycles != nil {
        count := int(engine_inst.blueprint.field_count)
        if count > 0 {
            mem.copy(out_cycles, raw_data(engine_inst.col_parse_cycles), count * size_of(u64))
        }
    }
}

@(export)
fixate_wait_for_space :: proc "c" (engine_ptr: rawptr) {
    context = runtime.default_context()
    engine_inst := transmute(^eng.EngineInstance)engine_ptr
    if engine_inst != nil {
        sync.sema_wait(&engine_inst.rb1_space_sem)
    }
}

@(export)
fixate_wait_for_data :: proc "c" (engine_ptr: rawptr) {
    context = runtime.default_context()
    engine_inst := transmute(^eng.EngineInstance)engine_ptr
    if engine_inst != nil {
        sync.sema_wait(&engine_inst.rb1_sem)
    }
}

// fixate_set_aggregates configures aggregate mode on an already-initialized engine.
// Must be called AFTER fixate_initialize and BEFORE the first fixate_next_rows call.
// agg_defs points to an array of agg_count FixateAggDef (each exactly 16 bytes).
// When agg_count == 0 the call is a no-op and agg_mode remains false.
@(export)
fixate_set_aggregates :: proc "c" (engine_ptr: rawptr, agg_count: i32, agg_defs: rawptr) {
    context = runtime.default_context()
    engine_inst := transmute(^eng.EngineInstance)engine_ptr
    if engine_inst == nil || agg_count <= 0 || agg_defs == nil do return

    // No allocation: agg_defs/agg_states live inline in EngineInstance (part of the
    // one-shot arena allocation). Copy the caller-owned defs into the inline array
    // and zero the accumulators. Clamp to MAX_AGGS for safety.
    n := int(agg_count)
    if n > eng.MAX_AGGS do n = eng.MAX_AGGS

    mem.copy(&engine_inst.agg_defs[0], agg_defs, n * size_of(eng.FixateAggDef))
    for i in 0..<n {
        engine_inst.agg_states[i] = {}
    }

    engine_inst.agg_count = i32(n)
    engine_inst.agg_mode = true
    engine_inst.agg_emitted = false
}
