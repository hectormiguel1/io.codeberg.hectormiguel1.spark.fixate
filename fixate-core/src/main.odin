package fixate

import "base:runtime"
import "core:mem"
import "core:sync"
import "core:time"

// EngineConfig defines configuration options matching Spark Options.
EngineConfig :: struct {
    mode:                  u8,     // 0 = FAILFAST, 1 = PERMISSIVE, 2 = DROPMALFORMED
    blank_as_null:         bool,   // Parse space-only fields as null
    zero_numerics_as_null: bool,   // Parse numeric 0 as null
    encoding:              u8,     // 0 = UTF-8, 1 = US-ASCII, 2 = ISO-8859-1 (Latin-1)
    null_guard:            [^]u8,  // Pointer to null guard sentinel string
    null_guard_len:        int,    // Length of null guard sentinel string (0 if none)
    corrupt_field_idx:     i32,    // Index of corrupt record field in schema (-1 if none)
    record_length:         int,    // Total length for delimiter-less records (0 if delimited)
    skip_header_lines:     i32,    // Number of lines to skip at the beginning of the file
    skip_trailer_lines:    i32,    // Number of lines to skip at the end of the file
    header_field_idx:      i32,    // Index of header record field in schema (-1 if none)
    trailer_field_idx:     i32,    // Index of trailer record field in schema (-1 if none)
    record_type_col_idx:   i32,    // Index of the column containing the record type indicator (-1 if none)
    header_indicator:      u8,     // Character indicating header, e.g., 'H'
    trailer_indicator:     u8,     // Character indicating trailer, e.g., 'T'
    data_indicator:        u8,     // Character indicating data, e.g., 'D'
}

// EngineInstance orchestrates raw compressed chunk buffering and synchronous record parsing.
EngineInstance :: struct {
    allocator:          mem.Allocator,
    arena:              mem.Arena,
    blueprint:          FieldDefinition,
    header_blueprint:   FieldDefinition,
    has_header_bp:      bool,
    trailer_blueprint:  FieldDefinition,
    has_trailer_bp:     bool,
    config:             EngineConfig,
    
    // Backing slices for manual memory cleanup
    null_guard_slice:   []u8,
    
    // Shared Ring Buffer 1 (Compressed chunks)
    rb1_header:         ^RingBuffer1Header,
    rb1_data:           []u8,
    rb1_data_ptr:       rawptr,
    rb1_sem:            sync.Sema,
    
    // Decompression & Parsing state (on the Spark thread)
    local_buf:          []u8,
    local_read_offset:  int,
    local_write_offset: int,
    dec:                Decompressor,
    dec_initialized:    bool,
    
    // Single row buffer (since Spark thread copies row bytes immediately)
    max_row_size:       int,
    row_buffer:         []u8,
    last_row_size:      i32,
    row_ready:          bool,
    pending_read_idx:   int,
    
    // Telemetry counters
    empty_stalls_count:   i64,
    empty_stalls_time_ns: i64,
    col_parse_cycles:     []u64,
    
    // Buffer pool for pending raw records (for trailer-by-count windowing)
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
    filters:            []FilterDefinition,
}

// MetricsStruct matches the telemetry layout on the Scala side
MetricsStruct :: struct {
    rb1_full_stalls_count:   i64,
    rb1_full_stalls_time_ns: i64,
    rb2_full_stalls_count:   i64,
    rb2_full_stalls_time_ns: i64,
    rb2_empty_stalls_count:   i64,
    rb2_empty_stalls_time_ns: i64,
}

// engine_blueprint_init initializes the blueprints in the engine context by performing a deep recursive copy.
engine_blueprint_init :: proc(
    engine: ^EngineInstance, 
    blueprint: ^FieldDefinition,
    header_blueprint: ^FieldDefinition,
    trailer_blueprint: ^FieldDefinition,
) {
    deep_copy_field_def(&engine.blueprint, blueprint)
    
    if header_blueprint != nil {
        deep_copy_field_def(&engine.header_blueprint, header_blueprint)
        engine.has_header_bp = true
    } else {
        engine.has_header_bp = false
    }
    
    if trailer_blueprint != nil {
        deep_copy_field_def(&engine.trailer_blueprint, trailer_blueprint)
        engine.has_trailer_bp = true
    } else {
        engine.has_trailer_bp = false
    }
}

// engine_config_init copies the configurations and allocates null guards.
engine_config_init :: proc(engine: ^EngineInstance, config: ^EngineConfig) {
    engine.config = config^
    if config.null_guard_len > 0 {
        engine.null_guard_slice = make([]u8, config.null_guard_len)
        mem.copy(raw_data(engine.null_guard_slice), config.null_guard, config.null_guard_len)
        engine.config.null_guard = transmute([^]u8)raw_data(engine.null_guard_slice)
    }
}

// engine_queues_init allocates the off-heap region for Ring Buffer 1.
engine_queues_init :: proc(engine: ^EngineInstance, rb1_size: int) {
    rb1_total_size := size_of(RingBuffer1Header) + rb1_size
    rb1_mem, _ := mem.alloc_bytes(rb1_total_size, 8, engine.allocator)
    engine.rb1_header = transmute(^RingBuffer1Header)raw_data(rb1_mem)
    engine.rb1_header.capacity = i64(rb1_size)
    engine.rb1_header.write_ptr = 0
    engine.rb1_header.read_ptr = 0
    engine.rb1_header.eof = 0
    engine.rb1_header.full_stalls_count = 0
    engine.rb1_header.full_stalls_time_ns = 0
    
    engine.rb1_data = rb1_mem[size_of(RingBuffer1Header):]
    engine.rb1_data_ptr = raw_data(engine.rb1_data)
}

// engine_row_buffer_init pre-allocates a single UnsafeRow buffer.
engine_row_buffer_init :: proc(engine: ^EngineInstance) {
    calculated := calculate_max_row_size(&engine.blueprint)
    engine.max_row_size = calculated + 65536
    engine.row_buffer, _ = mem.alloc_bytes(engine.max_row_size, 8, engine.allocator)
}

// Returns the exact size of deep copying a FieldDefinition recursively.
calculate_field_def_copy_size :: proc(def: ^FieldDefinition) -> int {
    if def == nil {
        return 0
    }
    size := size_of(FieldDefinition)
    if def.field_count > 0 && def.nested_fields != nil {
        size += int(def.field_count) * size_of(FieldDefinition)
        nested_slice := (transmute([^]FieldDefinition)def.nested_fields)[:def.field_count]
        for i in 0..<def.field_count {
            size += calculate_field_def_copy_size(&nested_slice[i])
        }
    }
    if def.array_element != nil {
        size += calculate_field_def_copy_size(def.array_element)
    }
    if def.true_value_len > 0 && def.true_value_ptr != nil {
        size += int(def.true_value_len) + 64
    }
    return size
}

// Calculates the total memory needed by the Odin engine.
@(export)
fixate_get_required_memory_size :: proc "c" (
    blueprint: ^FieldDefinition,
    header_blueprint: ^FieldDefinition,
    trailer_blueprint: ^FieldDefinition,
    config: ^EngineConfig,
    pool_capacity: i32,
    rb1_size: int,
    rb2_slots: int,
    limit: i32,
    filter_count: i32,
    filters: ^FilterDefinition,
) -> int {
    context = runtime.default_context()
    
    total_size := 0
    
    // 1. EngineInstance struct size (plus alignment padding)
    total_size += size_of(EngineInstance) + 64
    
    // 2. Blueprint copies
    total_size += calculate_field_def_copy_size(blueprint) + 64
    if header_blueprint != nil {
        total_size += calculate_field_def_copy_size(header_blueprint) + 64
    }
    if trailer_blueprint != nil {
        total_size += calculate_field_def_copy_size(trailer_blueprint) + 64
    }
    
    // 3. Null guard slice
    if config != nil && config.null_guard_len > 0 {
        total_size += int(config.null_guard_len) + 64
    }
    
    // 4. Ring Buffer 1
    total_size += size_of(RingBuffer1Header) + rb1_size + 64
    
    // 5. Single Row Buffer
    max_row_size := calculate_max_row_size(blueprint) + 65536
    total_size += max_row_size + 64
    
    // 6. Pending raw pool (skip trailer lines)
    if config != nil {
        T := int(config.skip_trailer_lines)
        if T > 0 {
            total_size += T * size_of([]u8) + 64
            total_size += T * size_of(int) + 64
            total_size += T * (65536 + 64)
        }
    }
    
    // 7. Local decompression buffer (1MB)
    total_size += 1024 * 1024 + 64
    
    // 8. General alignment padding safety buffer
    total_size += 128 * 1024 // 128KB safety block
    
    // 9. Filters and their copied string values safety block
    if filter_count > 0 {
        total_size += int(filter_count) * size_of(FilterDefinition) + 16384
    }
    
    // 10. Column cycle telemetry counters
    total_size += int(blueprint.field_count) * size_of(u64) + 64
    
    return total_size
}

// fixate_initialize is the C-ABI export to initialize the engine context.
@(export)
fixate_initialize :: proc "c" (
    blueprint: ^FieldDefinition,
    header_blueprint: ^FieldDefinition,
    trailer_blueprint: ^FieldDefinition,
    config: ^EngineConfig,
    pool_capacity: i32,
    rb1_size: int,
    rb2_slots: int,
    delimiter: u8,
    arena_ptr: rawptr,
    arena_size: int,
    limit: i32,
    filter_count: i32,
    filters: ^FilterDefinition,
) -> rawptr {
    context = runtime.default_context()
    
    temp_arena: mem.Arena
    mem.arena_init(&temp_arena, ([^]u8)(arena_ptr)[:arena_size])
    allocator := mem.arena_allocator(&temp_arena)
    
    engine, err := new(EngineInstance, allocator)
    if err != nil || engine == nil {
        return nil
    }
    
    engine.arena = temp_arena
    engine.allocator = mem.arena_allocator(&engine.arena)
    
    context.allocator = engine.allocator
    
    engine_blueprint_init(engine, blueprint, header_blueprint, trailer_blueprint)
    engine_config_init(engine, config)
    
    engine.delimiter = delimiter
    engine.eof_signaled = false
    engine.destroy_requested = false
    engine.error_flagged = false
    engine.lines_parsed = 0
    engine.pending_count = 0
    
    engine.limit = limit
    engine.emitted_count = 0
    
    if filter_count > 0 && filters != nil {
        engine.filter_count = filter_count
        engine.filters = make([]FilterDefinition, filter_count, engine.allocator)
        for i in 0..<filter_count {
            src_filter := &(([^]FilterDefinition)(filters))[i]
            dst_filter := &engine.filters[i]
            dst_filter^ = src_filter^
            
            if src_filter.val_str_len > 0 && src_filter.val_str_ptr != nil {
                str_mem := make([]u8, src_filter.val_str_len, engine.allocator)
                mem.copy(raw_data(str_mem), src_filter.val_str_ptr, int(src_filter.val_str_len))
                dst_filter.val_str_ptr = transmute([^]u8)raw_data(str_mem)
            } else {
                dst_filter.val_str_ptr = nil
            }
        }
    } else {
        engine.filter_count = 0
        engine.filters = nil
    }
    
    T := int(config.skip_trailer_lines)
    if T > 0 {
        engine.pending_raw_pool = make([][]u8, T)
        engine.pending_raw_lens = make([]int, T)
        for i in 0..<T {
            engine.pending_raw_pool[i], _ = mem.alloc_bytes(65536, 8, engine.allocator)
        }
    }
    
    engine_queues_init(engine, rb1_size)
    engine_row_buffer_init(engine)
    
    // Allocate decompression workspace
    engine.local_buf = make([]u8, 1024 * 1024, engine.allocator)
    engine.col_parse_cycles = make([]u64, blueprint.field_count, engine.allocator)
    engine.local_read_offset = 0
    engine.local_write_offset = 0
    engine.pending_read_idx = 0
    engine.row_ready = false
    engine.last_row_size = 0
    engine.empty_stalls_count = 0
    engine.empty_stalls_time_ns = 0
    
    if decompressor_init(&engine.dec, 47) {
        engine.dec_initialized = true
    } else {
        engine.error_flagged = true
    }
    
    return engine
}

// fixate_destroy is the C-ABI export to clean up resources.
@(export)
fixate_destroy :: proc "c" (engine_ptr: rawptr) {
    engine := transmute(^EngineInstance)engine_ptr
    if engine == nil {
        return
    }
    context = runtime.default_context()
    context.allocator = engine.allocator
    
    engine.destroy_requested = true
    engine.eof_signaled = true
    sync.sema_post(&engine.rb1_sem)
    
    if engine.dec_initialized {
        decompressor_destroy(&engine.dec)
    }
}

// fixate_get_raw_buffer_address is the C-ABI export to retrieve Ring Buffer 1's starting offset address.
@(export)
fixate_get_raw_buffer_address :: proc "c" (engine_ptr: rawptr) -> uintptr {
    engine := transmute(^EngineInstance)engine_ptr
    if engine == nil {
        return 0
    }
    return uintptr(rawptr(engine.rb1_header))
}

// fixate_notify_pushed is the C-ABI export to wake the parsing thread.
@(export)
fixate_notify_pushed :: proc "c" (engine_ptr: rawptr) {
    engine := transmute(^EngineInstance)engine_ptr
    if engine == nil {
        return
    }
    sync.sema_post(&engine.rb1_sem)
}

// fixate_signal_eof is the C-ABI export to signal that Thread 1 has completed writing raw chunk streams.
@(export)
fixate_signal_eof :: proc "c" (engine_ptr: rawptr) {
    engine := transmute(^EngineInstance)engine_ptr
    if engine == nil {
        return
    }
    engine.eof_signaled = true
    sync.sema_post(&engine.rb1_sem)
}

// fixate_get_output_buffer_address stub for backwards compatibility.
@(export)
fixate_get_output_buffer_address :: proc "c" (engine_ptr: rawptr) -> uintptr {
    return 0
}

// fixate_next_row parses and returns the physical address of the next UnsafeRow.
@(export)
fixate_next_row :: proc "c" (engine_ptr: rawptr, out_size: ^i32) -> rawptr {
    context = runtime.default_context()
    engine := transmute(^EngineInstance)engine_ptr
    if engine == nil || engine.error_flagged {
        if out_size != nil do out_size^ = -1
        return nil
    }
    context.allocator = engine.allocator

    engine.row_ready = false

    for !engine.row_ready {
        if engine.destroy_requested {
            break
        }
        
        if parse_next_record(engine) {
            continue
        }
        
        unread := rb1_unread_data(engine.rb1_header)
        
        if unread == 0 {
            if engine.eof_signaled {
                // If EOF has been signaled, handle remaining buffer content
                if engine.local_write_offset > engine.local_read_offset {
                    if parse_next_record(engine) {
                        continue
                    }
                    parser_thread_handle_eof(engine, engine.local_buf[:], engine.local_read_offset, engine.local_write_offset)
                    engine.local_read_offset = 0
                    engine.local_write_offset = 0
                    if engine.row_ready {
                        break
                    }
                }
                
                // Emit trailing skip lines if configured
                T := int(engine.config.skip_trailer_lines)
                if T > 0 && engine.pending_read_idx < engine.pending_count {
                    if engine.config.trailer_field_idx >= 0 {
                        idx := engine.pending_read_idx
                        record := engine.pending_raw_pool[idx][:engine.pending_raw_lens[idx]]
                        write_trailer_row(engine, record)
                    }
                    engine.pending_read_idx += 1
                    if engine.row_ready {
                        break
                    }
                    continue
                }
                
                // Completely finished
                break
            }

            // Stalled waiting for input from Thread 1
            start_time := time.now()
            engine.empty_stalls_count += 1

            sync.sema_wait(&engine.rb1_sem)

            duration := time.since(start_time)
            engine.empty_stalls_time_ns += i64(duration)
            continue
        }
        
        if !parser_thread_ensure_buffer_space(engine, engine.local_buf[:], &engine.local_read_offset, &engine.local_write_offset) {
            break
        }
        
        if !parser_thread_decompress_chunk(engine, &engine.dec, engine.local_buf[:], &engine.local_write_offset) {
            break
        }
        
        if engine.error_flagged {
            break
        }
    }

    if engine.error_flagged {
        if out_size != nil do out_size^ = -1
        return nil
    }

    if engine.row_ready {
        if out_size != nil do out_size^ = engine.last_row_size
        return raw_data(engine.row_buffer)
    }

    if out_size != nil do out_size^ = 0
    return nil
}

// fixate_get_metrics retrieves aggregated execution telemetry.
@(export)
fixate_get_metrics :: proc "c" (engine_ptr: rawptr, out: ^MetricsStruct) {
    context = runtime.default_context()
    engine := transmute(^EngineInstance)engine_ptr
    if engine != nil && out != nil {
        out.rb1_full_stalls_count = engine.rb1_header.full_stalls_count
        out.rb1_full_stalls_time_ns = engine.rb1_header.full_stalls_time_ns
        out.rb2_full_stalls_count = 0
        out.rb2_full_stalls_time_ns = 0
        out.rb2_empty_stalls_count = engine.empty_stalls_count
        out.rb2_empty_stalls_time_ns = engine.empty_stalls_time_ns
    }
}

// fixate_get_column_cycles retrieves the accumulated CPU cycles per column.
@(export)
fixate_get_column_cycles :: proc "c" (engine_ptr: rawptr, out_cycles: ^u64) {
    context = runtime.default_context()
    engine := transmute(^EngineInstance)engine_ptr
    if engine != nil && out_cycles != nil {
        count := int(engine.blueprint.field_count)
        if count > 0 {
            mem.copy(out_cycles, raw_data(engine.col_parse_cycles), count * size_of(u64))
        }
    }
}
