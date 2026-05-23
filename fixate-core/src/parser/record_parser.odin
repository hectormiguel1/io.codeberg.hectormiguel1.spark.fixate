package parser

import "core:mem"
@(require) import "core:time"

import bp "../blueprint"
import "../engine"
import "../writer"
import ag "../aggregate"

// Compile-time gate for per-column parse-cycle profiling (rdtsc in the hot loop).
// Enable with `-define:FIXATE_PROFILE=true`. Off by default: the two rdtsc reads
// per field per row serialize the CPU pipeline and dominate full-schema throughput.
PROFILE_COLUMNS :: #config(FIXATE_PROFILE, false)

RecordType :: enum {
    Data,
    Header,
    Trailer,
}

determine_record_type :: proc(engine: ^engine.EngineInstance, record: []u8) -> RecordType {
    if engine.config.record_type_col_idx >= 0 {
        col_idx := int(engine.config.record_type_col_idx)
        child := &engine.blueprint.nested_fields[col_idx]
        start := int(child.offset)
        length := int(child.length)
        if start + length <= len(record) {
            field_val := record[start : start + length]
            trimmed := writer.trim_space_bytes(field_val)
            if len(trimmed) > 0 {
                char := trimmed[0]
                if char == engine.config.header_indicator do return .Header
                if char == engine.config.trailer_indicator do return .Trailer
                if char == engine.config.data_indicator do return .Data
            }
        }
    }
    if engine.lines_parsed < int(engine.config.skip_header_lines) {
        return .Header
    }
    return .Data
}

parse_next_record_delimited :: proc(engine: ^engine.EngineInstance) -> bool {
    delim_pos := -1
    bytes_to_scan := engine.local_write_offset - engine.local_read_offset
    if bytes_to_scan > 0 {
        slice_to_scan := engine.local_buf[engine.local_read_offset : engine.local_write_offset]
        idx := engine.char_search_fn(raw_data(slice_to_scan), engine.delimiter, len(slice_to_scan))
        if idx >= 0 {
            delim_pos = engine.local_read_offset + idx
        }
    }
    if delim_pos == -1 do return false
    
    record_slice := engine.local_buf[engine.local_read_offset : delim_pos]
    if len(record_slice) > 0 && record_slice[len(record_slice) - 1] == '\r' {
        record_slice = record_slice[:len(record_slice) - 1]
    }
    parse_single_record(engine, record_slice)
    engine.local_read_offset = delim_pos + 1
    return true
}

parse_next_record_fixed :: proc(engine: ^engine.EngineInstance) -> bool {
    record_len := engine.config.record_length
    if engine.local_write_offset - engine.local_read_offset >= record_len {
        record_slice := engine.local_buf[engine.local_read_offset : engine.local_read_offset + record_len]
        parse_single_record(engine, record_slice)
        engine.local_read_offset += record_len
        return true
    }
    return false
}

parse_next_record :: proc(engine: ^engine.EngineInstance) -> bool {
    if engine.config.record_length == 0 {
        return parse_next_record_delimited(engine)
    }
    return parse_next_record_fixed(engine)
}

validate_record_bounds :: proc(engine: ^engine.EngineInstance, record: []u8) -> (ok: bool) {
    if engine.config.record_length > 0 {
        if len(record) != engine.config.record_length do return false
        // All field offsets pre-validated against record_length at init; the
        // per-field loop below would be redundant.
        if engine.fixed_bounds_safe do return true
    }

    for i in 0..<engine.blueprint.field_count {
        if i32(i) == engine.config.corrupt_field_idx || i32(i) == engine.config.header_field_idx || i32(i) == engine.config.trailer_field_idx {
            continue
        }
        child := &engine.blueprint.nested_fields[i]
        if child.type_code != .Struct && child.type_code != .Array {
            start := int(child.offset)
            length := int(child.length)
            if start + length > len(record) do return false
        }
    }
    return true
}

check_string_filter :: proc(trimmed: []u8, filter: ^bp.FilterDefinition) -> bool {
    filter_str_slice := filter.val_str_ptr[:filter.val_str_len]
    cmp := mem.compare(trimmed, filter_str_slice)
    #partial switch filter.op {
    case .EqualTo:
        return cmp == 0
    case .LessThan:
        return cmp < 0
    case .LessThanOrEqual:
        return cmp <= 0
    case .GreaterThan:
        return cmp > 0
    case .GreaterThanOrEqual:
        return cmp >= 0
    }
    return true
}

check_int_filter :: proc(trimmed: []u8, filter: ^bp.FilterDefinition, zero_as_null: bool) -> bool {
    val, parse_ok := writer.parse_long_fast(trimmed)
    if !parse_ok do return false
    if val == 0 && zero_as_null do return false
    
    #partial switch filter.op {
    case .EqualTo:
        return i32(val) == filter.val_int
    case .LessThan:
        return i32(val) < filter.val_int
    case .LessThanOrEqual:
        return i32(val) <= filter.val_int
    case .GreaterThan:
        return i32(val) > filter.val_int
    case .GreaterThanOrEqual:
        return i32(val) >= filter.val_int
    }
    return true
}

check_long_filter :: proc(trimmed: []u8, filter: ^bp.FilterDefinition, zero_as_null: bool) -> bool {
    val, parse_ok := writer.parse_long_fast(trimmed)
    if !parse_ok do return false
    if val == 0 && zero_as_null do return false
    
    #partial switch filter.op {
    case .EqualTo:
        return val == filter.val_long
    case .LessThan:
        return val < filter.val_long
    case .LessThanOrEqual:
        return val <= filter.val_long
    case .GreaterThan:
        return val > filter.val_long
    case .GreaterThanOrEqual:
        return val >= filter.val_long
    }
    return true
}

check_single_filter :: proc(engine: ^engine.EngineInstance, record: []u8, filter: ^bp.FilterDefinition) -> bool {
    // Read the field by its self-described source location (resolved from the original
    // schema), NOT via the blueprint — the filter column may be pruned from the output.
    start := int(filter.src_offset)
    length := int(filter.src_length)
    if start + length > len(record) do return false
    
    trimmed := writer.trim_space_bytes(record[start : start + length])
    if writer.is_field_null(engine, trimmed) do return false
    
    #partial switch filter.type_code {
    case .String:
        return check_string_filter(trimmed, filter)
    case .Int:
        return check_int_filter(trimmed, filter, engine.config.zero_numerics_as_null)
    case .Long:
        return check_long_filter(trimmed, filter, engine.config.zero_numerics_as_null)
    }
    return true
}

evaluate_early_filters :: proc(engine: ^engine.EngineInstance, record: []u8) -> bool {
    for i in 0..<engine.filter_count {
        if !check_single_filter(engine, record, &engine.filters[i]) do return false
    }
    return true
}

parse_normal_fields :: proc(engine: ^engine.EngineInstance, record: []u8, wr: ^writer.UnsafeRowWriter) -> (corrupt: bool) {
    // The corrupt/header/trailer columns are special-cased only when configured.
    // In the common case all three indices are -1, so a single hoisted branch lets
    // the loop skip three per-field comparisons.
    has_special := engine.config.corrupt_field_idx >= 0 ||
                   engine.config.header_field_idx >= 0 ||
                   engine.config.trailer_field_idx >= 0

    for i in 0..<engine.schedule.top_level_count {
        if has_special {
            if i32(i) == engine.config.corrupt_field_idx do continue
            if i32(i) == engine.config.header_field_idx || i32(i) == engine.config.trailer_field_idx {
                writer.row_writer_write_null(wr, u32(i))
                continue
            }
        }

        inst := &engine.schedule.instructions[i]
        success: bool
        when PROFILE_COLUMNS {
            start_cycles := time.read_cycle_counter()
            success = writer.parse_field_flat(engine, record, inst, wr, engine.schedule.instructions)
            end_cycles := time.read_cycle_counter()
            engine.col_parse_cycles[i] += end_cycles - start_cycles
        } else {
            success = writer.parse_field_flat(engine, record, inst, wr, engine.schedule.instructions)
        }

        if !success {
            corrupt = true
            if engine.config.mode == .FailFast {
                engine.error_flagged = true
                return true
            }
            writer.row_writer_write_null(wr, u32(i))
        }
    }
    return corrupt
}

parse_normal_record :: proc(engine: ^engine.EngineInstance, record: []u8) {
    // In aggregate mode, accumulate into the agg accumulators instead of building an
    // output row. Pushed filters are applied first (filters are self-describing via
    // src_offset/len, so they work without the column being in the output blueprint),
    // then the surviving record is folded into the aggregates.
    if engine.agg_mode {
        if engine.filter_count > 0 && !evaluate_early_filters(engine, record) do return
        ag.agg_update_record(engine, record)
        return
    }

    if engine.limit > 0 && engine.emitted_count >= engine.limit {
        engine.destroy_requested = true
        return
    }
    if !validate_record_bounds(engine, record) {
        handle_malformed_record(engine, record)
        return
    }
    if !evaluate_early_filters(engine, record) do return

    row_buf := writer.get_row_buffer(engine)
    wr: writer.UnsafeRowWriter
    writer.row_writer_init(&wr, row_buf, engine.blueprint.field_count, engine)

    record_corrupt := parse_normal_fields(engine, record, &wr)
    if engine.error_flagged do return

    if !writer.handle_corrupt_record_fields(engine, record, record_corrupt, &wr) do return

    writer.commit_output_slot(engine, row_buf, &wr)
    engine.emitted_count += 1
    if engine.limit > 0 && engine.emitted_count >= engine.limit {
        engine.destroy_requested = true
    }
}

buffer_pending_record :: proc(engine: ^engine.EngineInstance, record: []u8, T: int) {
    if engine.pending_count < T {
        idx := engine.pending_count
        len_to_copy := min(len(record), len(engine.pending_raw_pool[idx]))
        mem.copy(raw_data(engine.pending_raw_pool[idx]), raw_data(record), len_to_copy)
        engine.pending_raw_lens[idx] = len_to_copy
        engine.pending_count += 1
    } else {
        oldest := engine.pending_raw_pool[0][:engine.pending_raw_lens[0]]
        parse_normal_record(engine, oldest)
        
        for i in 0..<T - 1 {
            mem.copy(raw_data(engine.pending_raw_pool[i]), raw_data(engine.pending_raw_pool[i + 1]), engine.pending_raw_lens[i + 1])
            engine.pending_raw_lens[i] = engine.pending_raw_lens[i + 1]
        }
        
        idx := T - 1
        len_to_copy := min(len(record), len(engine.pending_raw_pool[idx]))
        mem.copy(raw_data(engine.pending_raw_pool[idx]), raw_data(record), len_to_copy)
        engine.pending_raw_lens[idx] = len_to_copy
    }
}

parse_single_record :: proc(engine: ^engine.EngineInstance, record: []u8) {
    rec_type := determine_record_type(engine, record)
    engine.lines_parsed += 1
    
    if rec_type == .Header {
        if engine.config.header_field_idx >= 0 {
            writer.write_header_row(engine, record)
        }
        return
    }
    if rec_type == .Trailer {
        if engine.config.trailer_field_idx >= 0 {
            writer.write_trailer_row(engine, record)
        }
        return
    }
    
    T := int(engine.config.skip_trailer_lines)
    if T == 0 {
        parse_normal_record(engine, record)
    } else {
        buffer_pending_record(engine, record, T)
    }
}

parse_remaining_as_record :: proc(engine: ^engine.EngineInstance, record: []u8) {
    if len(record) > 0 {
        parse_single_record(engine, record)
    }
}

handle_malformed_record :: proc(engine: ^engine.EngineInstance, record: []u8) {
    if engine.config.mode == .FailFast {
        engine.error_flagged = true
    } else if engine.config.mode == .Permissive {
        writer.write_corrupt_row(engine, record)
    }
}
