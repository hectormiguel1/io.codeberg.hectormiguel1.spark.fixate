package fixate

import "core:mem"
import "core:time"

// UnsafeArrayWriter helps serialize array structures in UnsafeArrayData layout format.
UnsafeArrayWriter :: struct {
    buffer:                 []u8,
    num_elements:           u32,
    null_bitset_offset:     int,
    fixed_section_offset:   int,
    current_var_offset:     int,
}

// trim_space_bytes trims leading and trailing whitespace from a byte slice.
trim_space_bytes :: proc(s: []u8) -> []u8 {
    start := 0
    for start < len(s) && (s[start] == ' ' || s[start] == '\t' || s[start] == '\r' || s[start] == '\n') {
        start += 1
    }
    end := len(s)
    for end > start && (s[end - 1] == ' ' || s[end - 1] == '\t' || s[end - 1] == '\r' || s[end - 1] == '\n') {
        end -= 1
    }
    return s[start:end]
}

// parse_int_fast parses a 32-bit integer directly from a byte slice, ignoring leading/trailing whitespace.
parse_int_fast :: proc(s: []u8) -> (val: i32, ok: bool) {
    if len(s) == 0 {
        return 0, false
    }
    idx := 0
    for idx < len(s) && (s[idx] == ' ' || s[idx] == '\t' || s[idx] == '\r' || s[idx] == '\n') {
        idx += 1
    }
    if idx >= len(s) {
        return 0, false
    }
    neg := false
    if s[idx] == '-' {
        neg = true
        idx += 1
    } else if s[idx] == '+' {
        idx += 1
    }
    if idx >= len(s) {
        return 0, false
    }
    accum: i32 = 0
    has_digits := false
    for idx < len(s) {
        c := s[idx]
        if c >= '0' && c <= '9' {
            accum = accum * 10 + i32(c - '0')
            has_digits = true
            idx += 1
        } else {
            break
        }
    }
    if !has_digits {
        return 0, false
    }
    for idx < len(s) {
        c := s[idx]
        if c != ' ' && c != '\t' && c != '\r' && c != '\n' {
            return 0, false
        }
        idx += 1
    }
    return neg ? -accum : accum, true
}

// parse_long_fast parses a 64-bit integer directly from a byte slice, ignoring leading/trailing whitespace.
parse_long_fast :: proc(s: []u8) -> (val: i64, ok: bool) {
    if len(s) == 0 {
        return 0, false
    }
    idx := 0
    for idx < len(s) && (s[idx] == ' ' || s[idx] == '\t' || s[idx] == '\r' || s[idx] == '\n') {
        idx += 1
    }
    if idx >= len(s) {
        return 0, false
    }
    neg := false
    if s[idx] == '-' {
        neg = true
        idx += 1
    } else if s[idx] == '+' {
        idx += 1
    }
    if idx >= len(s) {
        return 0, false
    }
    accum: i64 = 0
    has_digits := false
    for idx < len(s) {
        c := s[idx]
        if c >= '0' && c <= '9' {
            accum = accum * 10 + i64(c - '0')
            has_digits = true
            idx += 1
        } else {
            break
        }
    }
    if !has_digits {
        return 0, false
    }
    for idx < len(s) {
        c := s[idx]
        if c != ' ' && c != '\t' && c != '\r' && c != '\n' {
            return 0, false
        }
        idx += 1
    }
    return neg ? -accum : accum, true
}

// commit_output_slot registers the row ready state and size.
commit_output_slot :: proc(
    engine: ^EngineInstance,
    row_buf: []u8,
    writer: ^UnsafeRowWriter,
) {
    engine.last_row_size = i32(row_writer_get_size(writer))
    engine.row_ready = true
}

// handle_corrupt_record_fields handles corrupt record redirection or drops.
handle_corrupt_record_fields :: proc(
    engine: ^EngineInstance,
    record: []u8,
    record_corrupt: bool,
    writer: ^UnsafeRowWriter,
) -> (should_emit: bool) {
    if record_corrupt {
        if engine.config.mode == 2 { // DROPMALFORMED
            return false
        }
        if engine.config.corrupt_field_idx >= 0 {
            row_writer_write_string(writer, u32(engine.config.corrupt_field_idx), record, engine.config.encoding)
        }
    } else {
        if engine.config.corrupt_field_idx >= 0 {
            row_writer_write_null(writer, u32(engine.config.corrupt_field_idx))
        }
    }
    return true
}

// write_corrupt_row writes a fully corrupt row in permissive mode.
write_corrupt_row :: proc(engine: ^EngineInstance, record: []u8) {
    row_buf := engine.row_buffer
    writer: UnsafeRowWriter
    row_writer_init(&writer, row_buf, engine.blueprint.field_count)
    
    for i in 0..<engine.blueprint.field_count {
        if i32(i) != engine.config.corrupt_field_idx {
            row_writer_write_null(&writer, i)
        }
    }
    
    if engine.config.corrupt_field_idx >= 0 {
        row_writer_write_string(&writer, u32(engine.config.corrupt_field_idx), record, engine.config.encoding)
    }
    
    commit_output_slot(engine, row_buf, &writer)
}

// write_header_row writes a header record into a nested header struct.
write_header_row :: proc(engine: ^EngineInstance, record: []u8) {
    row_buf := engine.row_buffer
    writer: UnsafeRowWriter
    row_writer_init(&writer, row_buf, engine.blueprint.field_count)
    
    for i in 0..<engine.blueprint.field_count {
        row_writer_write_null(&writer, i)
    }
    
    if engine.config.record_type_col_idx >= 0 && engine.config.header_indicator != 0 {
        buf: [1]u8
        buf[0] = engine.config.header_indicator
        row_writer_write_string(&writer, u32(engine.config.record_type_col_idx), buf[:], engine.config.encoding)
    }
    
    if engine.has_header_bp && engine.config.header_field_idx >= 0 {
        write_nested_struct(engine, record, &engine.header_blueprint, &writer, u32(engine.config.header_field_idx))
    }
    
    commit_output_slot(engine, row_buf, &writer)
}

// write_trailer_row writes a trailer record into a nested trailer struct.
write_trailer_row :: proc(engine: ^EngineInstance, record: []u8) {
    row_buf := engine.row_buffer
    writer: UnsafeRowWriter
    row_writer_init(&writer, row_buf, engine.blueprint.field_count)
    
    for i in 0..<engine.blueprint.field_count {
        row_writer_write_null(&writer, i)
    }
    
    if engine.config.record_type_col_idx >= 0 && engine.config.trailer_indicator != 0 {
        buf: [1]u8
        buf[0] = engine.config.trailer_indicator
        row_writer_write_string(&writer, u32(engine.config.record_type_col_idx), buf[:], engine.config.encoding)
    }
    
    if engine.has_trailer_bp && engine.config.trailer_field_idx >= 0 {
        write_nested_struct(engine, record, &engine.trailer_blueprint, &writer, u32(engine.config.trailer_field_idx))
    }
    
    commit_output_slot(engine, row_buf, &writer)
}

// write_nested_struct serializes a nested struct recursively into the parent UnsafeRow variable-width section.
write_nested_struct :: proc(
    engine: ^EngineInstance,
    record: []u8,
    field_def: ^FieldDefinition,
    parent_writer: ^UnsafeRowWriter,
    field_idx: u32,
) -> (ok: bool) {
    offset := parent_writer.current_var_offset
    nested_buf := parent_writer.buffer[offset:]
    
    nested_writer: UnsafeRowWriter
    row_writer_init(&nested_writer, nested_buf, field_def.field_count)
    
    for i in 0..<field_def.field_count {
        child := &field_def.nested_fields[i]
        child_def := child^
        child_def.offset = field_def.offset + child.offset
        
        if !parse_recursive_field(engine, record, &child_def, &nested_writer, i) {
            return false
        }
    }
    
    nested_size := row_writer_get_size(&nested_writer)
    row_writer_clear_null(parent_writer, field_idx)
    offset_and_len := (u64(offset) << 32) | u64(u32(nested_size))
    slot_offset := parent_writer.null_bitset_size + int(field_idx) * 8
    slot_ptr := transmute(^u64)&parent_writer.buffer[slot_offset]
    slot_ptr^ = offset_and_len
    
    padded_len := (nested_size + 7) & ~int(7)
    parent_writer.current_var_offset += padded_len
    
    return true
}

// write_nested_array serializes an array recursively into the parent UnsafeRow variable-width section.
write_nested_array :: proc(
    engine: ^EngineInstance,
    record: []u8,
    field_def: ^FieldDefinition,
    parent_writer: ^UnsafeRowWriter,
    field_idx: u32,
) -> (ok: bool) {
    offset := parent_writer.current_var_offset
    array_buf := parent_writer.buffer[offset:]
    
    num_elements := field_def.array_count
    null_bitset_size := int((num_elements + 63) / 64) * 8
    elem_size := get_array_element_size(field_def.array_element)
    fixed_section_size := int(num_elements) * elem_size
    header_fixed_size := 8 + null_bitset_size + fixed_section_size
    
    if len(array_buf) < header_fixed_size {
        return false
    }
    
    (transmute(^u64)&array_buf[0])^ = u64(num_elements)
    mem.zero(raw_data(array_buf[8:]), null_bitset_size + fixed_section_size)
    
    array_writer: UnsafeArrayWriter
    array_writer.buffer = array_buf
    array_writer.num_elements = num_elements
    array_writer.null_bitset_offset = 8
    array_writer.fixed_section_offset = 8 + null_bitset_size
    array_writer.current_var_offset = header_fixed_size
    
    for i in 0..<num_elements {
        elem_def := field_def.array_element^
        elem_def.offset = field_def.offset + i * field_def.array_element.length
        
        if !parse_array_element(engine, record, &elem_def, &array_writer, i) {
            return false
        }
    }
    
    array_size := array_writer.current_var_offset
    row_writer_clear_null(parent_writer, field_idx)
    offset_and_len := (u64(offset) << 32) | u64(u32(array_size))
    slot_offset := parent_writer.null_bitset_size + int(field_idx) * 8
    slot_ptr := transmute(^u64)&parent_writer.buffer[slot_offset]
    slot_ptr^ = offset_and_len
    
    padded_len := (array_size + 7) & ~int(7)
    parent_writer.current_var_offset += padded_len
    
    return true
}

// parse_array_element decodes a single array item index and writes it to the UnsafeArrayWriter context.
parse_array_element :: proc(
    engine: ^EngineInstance,
    record: []u8,
    elem_def: ^FieldDefinition,
    array_writer: ^UnsafeArrayWriter,
    idx: u32,
) -> (ok: bool) {
    start := int(elem_def.offset)
    length := int(elem_def.length)
    if start + length > len(record) {
        array_writer_write_null(array_writer, idx)
        return true
    }
    
    field_slice := record[start : start + length]
    
    switch elem_def.type_code {
    case 0: // String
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
            array_writer_write_null(array_writer, idx)
            return true
        }
        array_writer_write_string(array_writer, idx, trimmed, engine.config.encoding)
        
    case 1: // Int
        val, parse_ok := parse_int_fast(field_slice)
        if !parse_ok {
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
                array_writer_write_null(array_writer, idx)
                return true
            }
            return false
        }
        if val == 0 && engine.config.zero_numerics_as_null {
            array_writer_write_null(array_writer, idx)
        } else {
            array_writer_write_int(array_writer, idx, val)
        }
        
    case 2: // Long
        val, parse_ok := parse_long_fast(field_slice)
        if !parse_ok {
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
                array_writer_write_null(array_writer, idx)
                return true
            }
            return false
        }
        if val == 0 && engine.config.zero_numerics_as_null {
            array_writer_write_null(array_writer, idx)
        } else {
            array_writer_write_long(array_writer, idx, val)
        }
        
    case 5: // Decimal
        val, parse_ok := parse_decimal_fast(field_slice, int(elem_def.scale))
        if !parse_ok {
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
                array_writer_write_null(array_writer, idx)
                return true
            }
            return false
        }
        if val == 0 && engine.config.zero_numerics_as_null {
            array_writer_write_null(array_writer, idx)
        } else {
            if elem_def.precision <= 18 {
                array_writer_write_long(array_writer, idx, i64(val))
            } else {
                array_writer_write_decimal_large(array_writer, idx, val)
            }
        }
        
    case 3: // Struct element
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
            array_writer_write_null(array_writer, idx)
            return true
        }
        
        offset := array_writer.current_var_offset
        nested_buf := array_writer.buffer[offset:]
        
        nested_writer: UnsafeRowWriter
        row_writer_init(&nested_writer, nested_buf, elem_def.field_count)
        
        for i in 0..<elem_def.field_count {
            child := &elem_def.nested_fields[i]
            child_def := child^
            child_def.offset = elem_def.offset + child.offset
            if !parse_recursive_field(engine, record, &child_def, &nested_writer, i) {
                return false
            }
        }
        
        nested_size := row_writer_get_size(&nested_writer)
        offset_and_len := (u64(offset) << 32) | u64(u32(nested_size))
        slot_offset := array_writer.fixed_section_offset + int(idx) * 8
        slot_ptr := transmute(^u64)&array_writer.buffer[slot_offset]
        slot_ptr^ = offset_and_len
        
        padded_len := (nested_size + 7) & ~int(7)
        array_writer.current_var_offset += padded_len
        
    case 6: // Boolean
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
            array_writer_write_null(array_writer, idx)
            return true
        }
        
        is_true := false
        if elem_def.true_value_len > 0 && elem_def.true_value_ptr != nil {
            true_bytes := elem_def.true_value_ptr[:elem_def.true_value_len]
            if mem.compare(trimmed, true_bytes) == 0 {
                is_true = true
            }
        } else {
            if len(trimmed) > 0 {
                if len(trimmed) == 4 && (trimmed[0] == 't' || trimmed[0] == 'T') &&
                   (trimmed[1] == 'r' || trimmed[1] == 'R') &&
                   (trimmed[2] == 'u' || trimmed[2] == 'U') &&
                   (trimmed[3] == 'e' || trimmed[3] == 'E') {
                    is_true = true
                } else if len(trimmed) == 1 && (trimmed[0] == 'T' || trimmed[0] == 't' || trimmed[0] == 'Y' || trimmed[0] == 'y' || trimmed[0] == '1') {
                    is_true = true
                }
            }
        }
        array_writer_write_boolean(array_writer, idx, is_true)
        
    case 4: // Nested arrays (unsupported)
        return false
    }
    
    return true
}

// parse_recursive_field decodes a field recursively, selecting structurally between structs, arrays, and primitive fields.
parse_recursive_field :: proc(
    engine: ^EngineInstance,
    record: []u8,
    field_def: ^FieldDefinition,
    writer: ^UnsafeRowWriter,
    field_idx: u32,
) -> (ok: bool) {
    if field_def.type_code == 3 {
        return write_nested_struct(engine, record, field_def, writer, field_idx)
    }
    
    if field_def.type_code == 4 {
        return write_nested_array(engine, record, field_def, writer, field_idx)
    }
    
    start := int(field_def.offset)
    length := int(field_def.length)
    if start + length > len(record) {
        row_writer_write_null(writer, field_idx)
        return true
    }
    
    field_slice := record[start : start + length]
    
    switch field_def.type_code {
    case 0: // String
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
            row_writer_write_null(writer, field_idx)
            return true
        }
        row_writer_write_string(writer, field_idx, trimmed, engine.config.encoding)
        
    case 1: // Int (32-bit)
        val, parse_ok := parse_int_fast(field_slice)
        if !parse_ok {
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
                row_writer_write_null(writer, field_idx)
                return true
            }
            return false
        }
        if val == 0 && engine.config.zero_numerics_as_null {
            row_writer_write_null(writer, field_idx)
        } else {
            row_writer_write_int(writer, field_idx, val)
        }
        
    case 2: // Long (64-bit)
        val, parse_ok := parse_long_fast(field_slice)
        if !parse_ok {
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
                row_writer_write_null(writer, field_idx)
                return true
            }
            return false
        }
        if val == 0 && engine.config.zero_numerics_as_null {
            row_writer_write_null(writer, field_idx)
        } else {
            row_writer_write_long(writer, field_idx, val)
        }
        
    case 5: // Decimal
        val, parse_ok := parse_decimal_fast(field_slice, int(field_def.scale))
        if !parse_ok {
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
                row_writer_write_null(writer, field_idx)
                return true
            }
            return false
        }
        if val == 0 && engine.config.zero_numerics_as_null {
            row_writer_write_null(writer, field_idx)
        } else {
            if field_def.precision <= 18 {
                row_writer_write_long(writer, field_idx, i64(val))
            } else {
                row_writer_write_decimal_large(writer, field_idx, val)
            }
        }
        
    case 6: // Boolean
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
            row_writer_write_null(writer, field_idx)
            return true
        }
        
        is_true := false
        if field_def.true_value_len > 0 && field_def.true_value_ptr != nil {
            true_bytes := field_def.true_value_ptr[:field_def.true_value_len]
            if mem.compare(trimmed, true_bytes) == 0 {
                is_true = true
            }
        } else {
            if len(trimmed) > 0 {
                if len(trimmed) == 4 && (trimmed[0] == 't' || trimmed[0] == 'T') &&
                   (trimmed[1] == 'r' || trimmed[1] == 'R') &&
                   (trimmed[2] == 'u' || trimmed[2] == 'U') &&
                   (trimmed[3] == 'e' || trimmed[3] == 'E') {
                    is_true = true
                } else if len(trimmed) == 1 && (trimmed[0] == 'T' || trimmed[0] == 't' || trimmed[0] == 'Y' || trimmed[0] == 'y' || trimmed[0] == '1') {
                    is_true = true
                }
            }
        }
        row_writer_write_boolean(writer, field_idx, is_true)
    }
    
    return true
}

// array_writer_write_null writes a null bit in the array writer null bitset.
array_writer_write_null :: proc(writer: ^UnsafeArrayWriter, idx: u32) {
    word_idx := idx / 64
    bit_idx := idx % 64
    word_ptr := transmute(^u64)&writer.buffer[writer.null_bitset_offset + int(word_idx) * 8]
    word_ptr^ |= (u64(1) << uint(bit_idx))
}

// array_writer_write_boolean writes a boolean in the fixed-width section of the array writer.
array_writer_write_boolean :: proc(writer: ^UnsafeArrayWriter, idx: u32, value: bool) {
    slot_offset := writer.fixed_section_offset + int(idx) * 1
    slot_ptr := transmute(^bool)&writer.buffer[slot_offset]
    slot_ptr^ = value
}

// array_writer_write_int writes an integer in the fixed-width section of the array writer.
array_writer_write_int :: proc(writer: ^UnsafeArrayWriter, idx: u32, value: i32) {
    slot_offset := writer.fixed_section_offset + int(idx) * 4
    slot_ptr := transmute(^i32)&writer.buffer[slot_offset]
    slot_ptr^ = value
}

// array_writer_write_long writes a long in the fixed-width section of the array writer.
array_writer_write_long :: proc(writer: ^UnsafeArrayWriter, idx: u32, value: i64) {
    slot_offset := writer.fixed_section_offset + int(idx) * 8
    slot_ptr := transmute(^i64)&writer.buffer[slot_offset]
    slot_ptr^ = value
}

// array_writer_write_string writes a string in the variable-width section and sets offset/length in the array fixed section.
array_writer_write_string :: proc(writer: ^UnsafeArrayWriter, idx: u32, value: []u8, encoding: u8) {
    length := len(value)
    if encoding == 2 { // LATIN1
        length = latin1_to_utf8_size(value)
    }
    offset := writer.current_var_offset
    
    offset_and_len := (u64(offset) << 32) | u64(u32(length))
    slot_offset := writer.fixed_section_offset + int(idx) * 8
    slot_ptr := transmute(^u64)&writer.buffer[slot_offset]
    slot_ptr^ = offset_and_len
    
    if length > 0 && offset + length <= len(writer.buffer) {
        if encoding == 2 { // LATIN1
            latin1_to_utf8_copy(writer.buffer[offset : offset + length], value)
        } else {
            mem.copy(&writer.buffer[offset], raw_data(value), length)
        }
    }
    
    padded_len := (length + 7) & ~int(7)
    writer.current_var_offset += padded_len
}

// array_writer_write_decimal_large writes a large decimal in the variable-width section and sets offset/length in the array fixed section.
array_writer_write_decimal_large :: proc(writer: ^UnsafeArrayWriter, idx: u32, value: i128) {
    // Temp space for serialization
    temp_buf: [16]u8
    length := i128_to_biginteger_bytes(value, temp_buf[:])
    
    offset := writer.current_var_offset
    offset_and_len := (u64(offset) << 32) | u64(u32(length))
    slot_offset := writer.fixed_section_offset + int(idx) * 8
    slot_ptr := transmute(^u64)&writer.buffer[slot_offset]
    slot_ptr^ = offset_and_len
    
    if length > 0 && offset + length <= len(writer.buffer) {
        mem.copy(&writer.buffer[offset], &temp_buf[0], length)
    }
    
    padded_len := (length + 7) & ~int(7)
    writer.current_var_offset += padded_len
}
