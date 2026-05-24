package writer

import "core:mem"
import bp "../blueprint"
import "../engine"
import dt "../datetime"

// Helper to write all nested fields within a structure using flat schedule.
write_nested_struct_flat :: proc(
    eng: ^engine.EngineInstance,
    record: []u8,
    inst: ^bp.ParseInstruction,
    parent_writer: ^UnsafeRowWriter,
    instructions: []bp.ParseInstruction,
) -> bool {
    offset := parent_writer.current_var_offset
    nested_buf := parent_writer.buffer[offset:]
    nested_writer: UnsafeRowWriter
    row_writer_init(&nested_writer, nested_buf, inst.nested_count, eng)
    
    for i in 0..<inst.nested_count {
        child_inst := &instructions[inst.nested_start + i]
        if !parse_field_flat(eng, record, child_inst, &nested_writer, instructions) {
            return false
        }
    }
    
    nested_size := row_writer_get_size(&nested_writer)
    slot_offset := parent_writer.null_bitset_size + int(inst.dst_field) * 8
    (transmute(^u64)&parent_writer.buffer[slot_offset])^ = (u64(offset) << 32) | u64(u32(nested_size))
    
    parent_writer.current_var_offset += (nested_size + 7) & ~int(7)
    return true
}

// Parses an array element slot from raw record bytes using flat schedule.
parse_array_element_flat :: proc(
    eng: ^engine.EngineInstance,
    record: []u8,
    inst: ^bp.ParseInstruction,
    array_writer: ^UnsafeArrayWriter,
    instructions: []bp.ParseInstruction,
) -> bool {
    start := int(inst.src_offset)
    length := int(inst.src_length)
    if start + length > len(record) {
        array_writer_write_null(array_writer, inst.dst_field)
        return true
    }
    trimmed := trim_space_bytes(record[start : start + length])
    if is_field_null(eng, trimmed) {
        array_writer_write_null(array_writer, inst.dst_field)
        return true
    }
    // Per-column null sentinel check.
    if inst.null_value_len > 0 && mem.compare(trimmed, inst.null_value_ptr[:inst.null_value_len]) == 0 {
        array_writer_write_null(array_writer, inst.dst_field)
        return true
    }

    #partial switch inst.type_code {
    case .String:
        array_writer_write_string(array_writer, inst.dst_field, trimmed, u8(eng.config.encoding))
    case .Boolean:
        is_true := evaluate_boolean_flat(trimmed, inst)
        array_writer_write_boolean(array_writer, inst.dst_field, is_true)
    case .Date:
        if inst.format_len > 0 {
            days, parse_ok := dt.parse_date(trimmed, inst.format_ptr[:inst.format_len])
            if !parse_ok do return false
            if days == 0 && eng.config.zero_numerics_as_null {
                array_writer_write_null(array_writer, inst.dst_field)
            } else {
                write_array_numeric_value(array_writer, inst.dst_field, i64(days), .Date)
            }
        } else {
            val, parse_ok := eng.dispatch.parse_long(trimmed)
            if !parse_ok || !check_numeric_bounds(val, inst.type_code) do return false
            if val == 0 && eng.config.zero_numerics_as_null {
                array_writer_write_null(array_writer, inst.dst_field)
            } else {
                write_array_numeric_value(array_writer, inst.dst_field, val, inst.type_code)
            }
        }
    case .Timestamp:
        if inst.format_len > 0 {
            micros, parse_ok := dt.parse_timestamp(trimmed, inst.format_ptr[:inst.format_len])
            if !parse_ok do return false
            if micros == 0 && eng.config.zero_numerics_as_null {
                array_writer_write_null(array_writer, inst.dst_field)
            } else {
                write_array_numeric_value(array_writer, inst.dst_field, micros, .Timestamp)
            }
        } else {
            val, parse_ok := eng.dispatch.parse_long(trimmed)
            if !parse_ok || !check_numeric_bounds(val, inst.type_code) do return false
            if val == 0 && eng.config.zero_numerics_as_null {
                array_writer_write_null(array_writer, inst.dst_field)
            } else {
                write_array_numeric_value(array_writer, inst.dst_field, val, inst.type_code)
            }
        }
    case .Byte, .Short, .Int, .Long:
        val, parse_ok := eng.dispatch.parse_long(trimmed)
        if !parse_ok || !check_numeric_bounds(val, inst.type_code) do return false
        if val == 0 && eng.config.zero_numerics_as_null {
            array_writer_write_null(array_writer, inst.dst_field)
        } else {
            write_array_numeric_value(array_writer, inst.dst_field, val, inst.type_code)
        }
    case .Double, .Float:
        val, parse_ok := eng.dispatch.parse_f64(trimmed)
        if !parse_ok do return false
        if val == 0.0 && eng.config.zero_numerics_as_null {
            array_writer_write_null(array_writer, inst.dst_field)
        } else {
            if inst.type_code == .Float {
                array_writer_write_float(array_writer, inst.dst_field, f32(val))
            } else {
                array_writer_write_double(array_writer, inst.dst_field, val)
            }
        }
    case .Decimal:
        val, parse_ok := eng.dispatch.parse_decimal(trimmed, int(inst.precision), int(inst.scale), int(eng.config.decimal_rounding_mode))
        if !parse_ok do return false
        if val == 0 && eng.config.zero_numerics_as_null {
            array_writer_write_null(array_writer, inst.dst_field)
        } else {
            if inst.precision <= 18 {
                array_writer_write_long(array_writer, inst.dst_field, i64(val))
            } else {
                array_writer_write_decimal_large(array_writer, inst.dst_field, val)
            }
        }
    case .Struct:
        if !write_array_struct_element_flat(eng, record, inst, array_writer, instructions) do return false
    case .Array:
        return false
    }
    return true
}

// Parses and writes structural elements inside arrays using flat schedule.
write_array_struct_element_flat :: proc(
    eng: ^engine.EngineInstance,
    record: []u8,
    inst: ^bp.ParseInstruction,
    array_writer: ^UnsafeArrayWriter,
    instructions: []bp.ParseInstruction,
) -> bool {
    offset := array_writer.current_var_offset
    nested_buf := array_writer.buffer[offset:]
    nested_writer: UnsafeRowWriter
    row_writer_init(&nested_writer, nested_buf, inst.nested_count, eng)
    
    for i in 0..<inst.nested_count {
        child_inst := &instructions[inst.nested_start + i]
        if !parse_field_flat(eng, record, child_inst, &nested_writer, instructions) {
            return false
        }
    }
    
    nested_size := row_writer_get_size(&nested_writer)
    slot_offset := array_writer.fixed_section_offset + int(inst.dst_field) * 8
    (transmute(^u64)&array_writer.buffer[slot_offset])^ = (u64(offset) << 32) | u64(u32(nested_size))
    array_writer.current_var_offset += (nested_size + 7) & ~int(7)
    return true
}

// Helper to write all nested arrays using flat schedule.
write_nested_array_flat :: proc(
    eng: ^engine.EngineInstance,
    record: []u8,
    inst: ^bp.ParseInstruction,
    parent_writer: ^UnsafeRowWriter,
    instructions: []bp.ParseInstruction,
) -> bool {
    offset := parent_writer.current_var_offset
    array_buf := parent_writer.buffer[offset:]
    num_elements := inst.array_count
    null_bitset_size := int((num_elements + 63) / 64) * 8
    
    elem_type := instructions[inst.nested_start].type_code
    elem_size := 8
    #partial switch elem_type {
    case .Int: elem_size = 4
    case .Long: elem_size = 8
    case .String: elem_size = 8
    case .Struct: elem_size = 8
    case .Array: elem_size = 8
    case .Boolean: elem_size = 1
    case .Double: elem_size = 8
    case .Float: elem_size = 4
    case .Short: elem_size = 2
    case .Byte: elem_size = 1
    case .Date: elem_size = 4
    case .Timestamp: elem_size = 8
    case .Decimal: elem_size = 8
    }
    
    fixed_section_size := int(num_elements) * elem_size
    header_fixed_size := 8 + null_bitset_size + fixed_section_size
    if len(array_buf) < header_fixed_size do return false
    
    array_writer: UnsafeArrayWriter
    write_nested_array_init(array_buf, num_elements, null_bitset_size, fixed_section_size, header_fixed_size, &array_writer)
    
    for i in 0..<num_elements {
        child_inst := &instructions[inst.nested_start + i]
        if !parse_array_element_flat(eng, record, child_inst, &array_writer, instructions) {
            return false
        }
    }
    
    array_size := array_writer.current_var_offset
    slot_offset := parent_writer.null_bitset_size + int(inst.dst_field) * 8
    (transmute(^u64)&parent_writer.buffer[slot_offset])^ = (u64(offset) << 32) | u64(u32(array_size))
    
    parent_writer.current_var_offset += (array_size + 7) & ~int(7)
    return true
}

// Parses a single flat-scheduled field.
parse_field_flat :: proc(
    eng: ^engine.EngineInstance,
    record: []u8,
    inst: ^bp.ParseInstruction,
    writer: ^UnsafeRowWriter,
    instructions: []bp.ParseInstruction,
) -> bool {
    trimmed: []u8
    is_null := false
    
    start := int(inst.src_offset)
    length := int(inst.src_length)
    if inst.type_code != .Struct && inst.type_code != .Array {
        // fixed_bounds_safe guarantees start+length <= record_length == len(record).
        if !eng.fixed_bounds_safe && start + length > len(record) {
            row_writer_write_null(writer, inst.dst_field)
            is_null = true
        } else {
            trimmed = trim_space_bytes(record[start : start + length])
            if is_field_null(eng, trimmed) {
                row_writer_write_null(writer, inst.dst_field)
                is_null = true
            }
        }
    } else {
        if !eng.fixed_bounds_safe && start > len(record) {
            row_writer_write_null(writer, inst.dst_field)
            is_null = true
        }
    }
    
    // Per-column null sentinel check (applied after global null checks).
    if !is_null && inst.null_value_len > 0 && mem.compare(trimmed, inst.null_value_ptr[:inst.null_value_len]) == 0 {
        row_writer_write_null(writer, inst.dst_field)
        is_null = true
    }

    if is_null do return true

    #partial switch inst.type_code {
    case .String:
        row_writer_write_string(writer, inst.dst_field, trimmed, u8(eng.config.encoding))
    case .Boolean:
        is_true := evaluate_boolean_flat(trimmed, inst)
        row_writer_write_boolean(writer, inst.dst_field, is_true)
    // Integer-family and Date/Timestamp scalar cases inline their bounds check and store
    // directly per concrete type. This collapses what was a triple switch on type_code
    // (the case switch here, then check_numeric_bounds, then write_numeric_value) into one,
    // and lets the typed store fold in via #force_inline.
    case .Byte:
        val, parse_ok := eng.dispatch.parse_long(trimmed)
        if !parse_ok || val < -128 || val > 127 do return false
        if val == 0 && eng.config.zero_numerics_as_null {
            row_writer_write_null(writer, inst.dst_field)
        } else {
            row_writer_write_byte(writer, inst.dst_field, u8(val))
        }
    case .Short:
        val, parse_ok := eng.dispatch.parse_long(trimmed)
        if !parse_ok || val < -32768 || val > 32767 do return false
        if val == 0 && eng.config.zero_numerics_as_null {
            row_writer_write_null(writer, inst.dst_field)
        } else {
            row_writer_write_short(writer, inst.dst_field, i16(val))
        }
    case .Int:
        val, parse_ok := eng.dispatch.parse_long(trimmed)
        if !parse_ok || val < -2147483648 || val > 2147483647 do return false
        if val == 0 && eng.config.zero_numerics_as_null {
            row_writer_write_null(writer, inst.dst_field)
        } else {
            row_writer_write_int(writer, inst.dst_field, i32(val))
        }
    case .Long:
        val, parse_ok := eng.dispatch.parse_long(trimmed)
        if !parse_ok do return false
        if val == 0 && eng.config.zero_numerics_as_null {
            row_writer_write_null(writer, inst.dst_field)
        } else {
            row_writer_write_long(writer, inst.dst_field, val)
        }
    case .Date:
        if inst.format_len > 0 {
            days, parse_ok := dt.parse_date(trimmed, inst.format_ptr[:inst.format_len])
            if !parse_ok do return false
            if days == 0 && eng.config.zero_numerics_as_null {
                row_writer_write_null(writer, inst.dst_field)
            } else {
                row_writer_write_int(writer, inst.dst_field, days)
            }
        } else {
            val, parse_ok := eng.dispatch.parse_long(trimmed)
            if !parse_ok || val < -2147483648 || val > 2147483647 do return false
            if val == 0 && eng.config.zero_numerics_as_null {
                row_writer_write_null(writer, inst.dst_field)
            } else {
                row_writer_write_int(writer, inst.dst_field, i32(val))
            }
        }
    case .Timestamp:
        if inst.format_len > 0 {
            micros, parse_ok := dt.parse_timestamp(trimmed, inst.format_ptr[:inst.format_len])
            if !parse_ok do return false
            if micros == 0 && eng.config.zero_numerics_as_null {
                row_writer_write_null(writer, inst.dst_field)
            } else {
                row_writer_write_long(writer, inst.dst_field, micros)
            }
        } else {
            val, parse_ok := eng.dispatch.parse_long(trimmed)
            if !parse_ok do return false
            if val == 0 && eng.config.zero_numerics_as_null {
                row_writer_write_null(writer, inst.dst_field)
            } else {
                row_writer_write_long(writer, inst.dst_field, val)
            }
        }
    case .Double, .Float:
        val, parse_ok := eng.dispatch.parse_f64(trimmed)
        if !parse_ok do return false
        if val == 0.0 && eng.config.zero_numerics_as_null {
            row_writer_write_null(writer, inst.dst_field)
        } else {
            if inst.type_code == .Float {
                row_writer_write_float(writer, inst.dst_field, f32(val))
            } else {
                row_writer_write_double(writer, inst.dst_field, val)
            }
        }
    case .Decimal:
        val, parse_ok := eng.dispatch.parse_decimal(trimmed, int(inst.precision), int(inst.scale), int(eng.config.decimal_rounding_mode))
        if !parse_ok do return false
        if val == 0 && eng.config.zero_numerics_as_null {
            row_writer_write_null(writer, inst.dst_field)
        } else {
            if inst.precision <= 18 {
                row_writer_write_long(writer, inst.dst_field, i64(val))
            } else {
                row_writer_write_decimal_large(writer, inst.dst_field, val)
            }
        }
    case .Struct:
        if !write_nested_struct_flat(eng, record, inst, writer, instructions) do return false
    case .Array:
        if !write_nested_array_flat(eng, record, inst, writer, instructions) do return false
    }
    return true
}

// Adaptation of evaluate_boolean taking ParseInstruction
evaluate_boolean_flat :: #force_inline proc(trimmed: []u8, inst: ^bp.ParseInstruction) -> bool {
    if inst.true_value_len > 0 && inst.true_value_ptr != nil {
        true_bytes := inst.true_value_ptr[:inst.true_value_len]
        return mem.compare(trimmed, true_bytes) == 0
    }
    if len(trimmed) == 0 do return false
    if len(trimmed) == 4 {
        return (trimmed[0] == 't' || trimmed[0] == 'T') &&
               (trimmed[1] == 'r' || trimmed[1] == 'R') &&
               (trimmed[2] == 'u' || trimmed[2] == 'U') &&
               (trimmed[3] == 'e' || trimmed[3] == 'E')
    }
    if len(trimmed) == 1 {
        c := trimmed[0]
        return c == 'T' || c == 't' || c == 'Y' || c == 'y' || c == '1'
    }
    return false
}
