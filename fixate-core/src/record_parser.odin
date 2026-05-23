package fixate

import "core:bytes"
import "core:mem"
import "core:time"

// RecordType distinguishes Headers, Trailers, and Data rows.
RecordType :: enum {
    Data,
    Header,
    Trailer,
}

// determine_record_type identifies the record classification type (Header, Trailer, or Data)
// of a raw byte slice record.
determine_record_type :: proc(engine: ^EngineInstance, record: []u8) -> RecordType {
    if engine.config.record_type_col_idx >= 0 {
        col_idx := int(engine.config.record_type_col_idx)
        child := &engine.blueprint.nested_fields[col_idx]
        start := int(child.offset)
        length := int(child.length)
        if start + length <= len(record) {
            field_val := record[start : start + length]
            trimmed := trim_space_bytes(field_val)
            if len(trimmed) > 0 {
                char := trimmed[0]
                if char == engine.config.header_indicator {
                    return .Header
                } else if char == engine.config.trailer_indicator {
                    return .Trailer
                } else if char == engine.config.data_indicator {
                    return .Data
                }
            }
        }
    }
    
    if engine.lines_parsed < int(engine.config.skip_header_lines) {
        return .Header
    }
    
    return .Data
}

// parse_next_record attempts to parse exactly one record from the decompression stream.
// Returns `true` if a record was successfully demarcated and parsed, `false` if more data is required.
parse_next_record :: proc(engine: ^EngineInstance) -> (parsed: bool) {
    if engine.config.record_length == 0 {
        delim_pos := -1
        bytes_to_scan := engine.local_write_offset - engine.local_read_offset
        if bytes_to_scan > 0 {
            slice_to_scan := engine.local_buf[engine.local_read_offset : engine.local_write_offset]
            idx := char_search_dispatch(raw_data(slice_to_scan), engine.delimiter, len(slice_to_scan))
            if idx >= 0 {
                delim_pos = engine.local_read_offset + idx
            }
        }
        
        if delim_pos == -1 {
            return false // Needs more data
        }
        
        record_slice := engine.local_buf[engine.local_read_offset : delim_pos]
        if len(record_slice) > 0 && record_slice[len(record_slice) - 1] == '\r' {
            record_slice = record_slice[:len(record_slice) - 1]
        }
        
        parse_single_record(engine, record_slice)
        engine.local_read_offset = delim_pos + 1
        return true
    } else {
        record_len := engine.config.record_length
        if engine.local_write_offset - engine.local_read_offset >= record_len {
            record_slice := engine.local_buf[engine.local_read_offset : engine.local_read_offset + record_len]
            parse_single_record(engine, record_slice)
            engine.local_read_offset += record_len
            return true
        }
        return false // Needs more data
    }
}

// validate_record_bounds validates record boundary rules.
validate_record_bounds :: proc(engine: ^EngineInstance, record: []u8) -> (ok: bool) {
    if engine.config.record_length > 0 && len(record) != engine.config.record_length {
        return false
    }
    
    for i in 0..<engine.blueprint.field_count {
        if i32(i) == engine.config.corrupt_field_idx || i32(i) == engine.config.header_field_idx || i32(i) == engine.config.trailer_field_idx {
            continue
        }
        child := &engine.blueprint.nested_fields[i]
        if child.type_code < 3 { // Primitive types
            start := int(child.offset)
            length := int(child.length)
            if start + length > len(record) {
                return false
            }
        }
    }
    
    return true
}

// evaluate_early_filters parses and checks filters on stack variables with zero allocation.
evaluate_early_filters :: proc(engine: ^EngineInstance, record: []u8) -> (passed: bool) {
    if engine.filter_count == 0 {
        return true
    }
    
    for i in 0..<engine.filter_count {
        filter := &engine.filters[i]
        col_idx := int(filter.field_idx)
        if col_idx < 0 || col_idx >= int(engine.blueprint.field_count) {
            continue
        }
        child := &engine.blueprint.nested_fields[col_idx]
        
        start := int(child.offset)
        length := int(child.length)
        if start + length > len(record) {
            return false
        }
        
        field_slice := record[start : start + length]
        trimmed := trim_space_bytes(field_slice)
        
        is_null := false
        if engine.config.blank_as_null && len(trimmed) == 0 {
            is_null = true
        } else if engine.config.null_guard_len > 0 {
            guard_bytes := engine.null_guard_slice
            if mem.compare(trimmed, guard_bytes) == 0 {
                is_null = true
            }
        }
        
        if is_null {
            return false
        }
        
        switch filter.type_code {
        case 0: // String
            filter_str_slice := filter.val_str_ptr[:filter.val_str_len]
            cmp := mem.compare(trimmed, filter_str_slice)
            
            #partial switch filter.op {
            case .EqualTo:
                if cmp != 0 do return false
            case .LessThan:
                if cmp >= 0 do return false
            case .LessThanOrEqual:
                if cmp > 0 do return false
            case .GreaterThan:
                if cmp <= 0 do return false
            case .GreaterThanOrEqual:
                if cmp < 0 do return false
            }
            
        case 1: // Int
            val, parse_ok := parse_int_fast(trimmed)
            if !parse_ok do return false
            
            if val == 0 && engine.config.zero_numerics_as_null {
                return false
            }
            
            #partial switch filter.op {
            case .EqualTo:
                if val != filter.val_int do return false
            case .LessThan:
                if val >= filter.val_int do return false
            case .LessThanOrEqual:
                if val > filter.val_int do return false
            case .GreaterThan:
                if val <= filter.val_int do return false
            case .GreaterThanOrEqual:
                if val < filter.val_int do return false
            }
            
        case 2: // Long
            val, parse_ok := parse_long_fast(trimmed)
            if !parse_ok do return false
            
            if val == 0 && engine.config.zero_numerics_as_null {
                return false
            }
            
            #partial switch filter.op {
            case .EqualTo:
                if val != filter.val_long do return false
            case .LessThan:
                if val >= filter.val_long do return false
            case .LessThanOrEqual:
                if val > filter.val_long do return false
            case .GreaterThan:
                if val <= filter.val_long do return false
            case .GreaterThanOrEqual:
                if val < filter.val_long do return false
            }
        }
    }
    
    return true
}

// parse_normal_record parses a normal data record and commits it to the row buffer.
parse_normal_record :: proc(engine: ^EngineInstance, record: []u8) {
    if engine.limit > 0 && engine.emitted_count >= engine.limit {
        engine.destroy_requested = true
        return
    }

    if !validate_record_bounds(engine, record) {
        handle_malformed_record(engine, record)
        return
    }
    
    if !evaluate_early_filters(engine, record) {
        return
    }
    
    row_buf := engine.row_buffer
    writer: UnsafeRowWriter
    row_writer_init(&writer, row_buf, engine.blueprint.field_count)
    
    record_corrupt := false
    for i in 0..<engine.blueprint.field_count {
        if i32(i) == engine.config.corrupt_field_idx {
            continue
        }
        
        // Skip header and trailer fields in data rows
        if i32(i) == engine.config.header_field_idx || i32(i) == engine.config.trailer_field_idx {
            row_writer_write_null(&writer, u32(i))
            continue
        }
        
        child := &engine.blueprint.nested_fields[i]
        start_cycles := time.read_cycle_counter()
        success := parse_recursive_field(engine, record, child, &writer, u32(i))
        end_cycles := time.read_cycle_counter()
        engine.col_parse_cycles[i] += end_cycles - start_cycles
        
        if !success {
            record_corrupt = true
            if engine.config.mode == 0 { // FAILFAST
                engine.error_flagged = true
                return
            }
            row_writer_write_null(&writer, u32(i))
        }
    }
    
    if !handle_corrupt_record_fields(engine, record, record_corrupt, &writer) {
        return
    }
    
    commit_output_slot(engine, row_buf, &writer)
    engine.emitted_count += 1
    
    if engine.limit > 0 && engine.emitted_count >= engine.limit {
        engine.destroy_requested = true
    }
}

// parse_single_record parses a single record byte slice into an UnsafeRow or buffers it
// if it might be a trailer record.
parse_single_record :: proc(engine: ^EngineInstance, record: []u8) {
    rec_type := determine_record_type(engine, record)
    engine.lines_parsed += 1
    
    if rec_type == .Header {
        if engine.config.header_field_idx >= 0 {
            write_header_row(engine, record)
        }
        return
    }
    
    if rec_type == .Trailer {
        if engine.config.trailer_field_idx >= 0 {
            write_trailer_row(engine, record)
        }
        return
    }
    
    T := int(engine.config.skip_trailer_lines)
    if T == 0 {
        parse_normal_record(engine, record)
    } else {
        if engine.pending_count < T {
            idx := engine.pending_count
            len_to_copy := min(len(record), len(engine.pending_raw_pool[idx]))
            mem.copy(raw_data(engine.pending_raw_pool[idx]), raw_data(record), len_to_copy)
            engine.pending_raw_lens[idx] = len_to_copy
            engine.pending_count += 1
        } else {
            oldest_record := engine.pending_raw_pool[0][:engine.pending_raw_lens[0]]
            parse_normal_record(engine, oldest_record)
            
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
}

// parse_remaining_as_record parses the remaining buffer content as the final record when EOF is hit.
parse_remaining_as_record :: proc(engine: ^EngineInstance, record: []u8) {
    if len(record) > 0 {
        parse_single_record(engine, record)
    }
}

// handle_malformed_record handles a malformed/partial record.
handle_malformed_record :: proc(engine: ^EngineInstance, record: []u8) {
    if engine.config.mode == 0 { // FAILFAST
        engine.error_flagged = true
    } else if engine.config.mode == 1 { // PERMISSIVE
        write_corrupt_row(engine, record)
    }
}
