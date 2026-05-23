package writer

import "core:mem"
import "core:strconv"
import bp "../blueprint"
import "../engine"
import "../decimal"

// Dispatches a validated 64-bit array numeric element to the target slot.
//
// Parameters:
//   writer: UnsafeArrayWriter pointer.
//   idx: Target element index in array.
//   val: Parsed 64-bit integer.
//   type_code: Target type code.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
write_array_numeric_value :: proc(writer: ^UnsafeArrayWriter, idx: u32, val: i64, type_code: bp.FieldType) {
    #partial switch type_code {
    case .Byte:
        array_writer_write_byte(writer, idx, u8(val))
    case .Short:
        array_writer_write_short(writer, idx, i16(val))
    case .Int, .Date:
        array_writer_write_int(writer, idx, i32(val))
    case .Long, .Timestamp:
        array_writer_write_long(writer, idx, val)
    }
}

// Parses and writes integer-backed array elements.
//
// Parameters:
//   eng: Pointer to the active EngineInstance.
//   trimmed: Cleaned array element slice.
//   type_code: Target type code.
//   writer: UnsafeArrayWriter pointer.
//   idx: Target index.
//
// Returns:
//   ok: True if successfully parsed and written.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
parse_and_write_array_numeric :: proc(eng: ^engine.EngineInstance, trimmed: []u8, type_code: bp.FieldType, writer: ^UnsafeArrayWriter, idx: u32) -> bool {
    val, ok := parse_long_fast(trimmed)
    if !ok || !check_numeric_bounds(val, type_code) do return false
    
    if val == 0 && eng.config.zero_numerics_as_null {
        array_writer_write_null(writer, idx)
    } else {
        write_array_numeric_value(writer, idx, val, type_code)
    }
    return true
}

// Parses and writes floating-point array elements.
//
// Parameters:
//   eng: Pointer to the active EngineInstance.
//   trimmed: Cleaned array element slice.
//   type_code: Float or Double.
//   writer: UnsafeArrayWriter pointer.
//   idx: Target index.
//
// Returns:
//   ok: True if successfully parsed and written.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
parse_and_write_array_float_double :: proc(eng: ^engine.EngineInstance, trimmed: []u8, type_code: bp.FieldType, writer: ^UnsafeArrayWriter, idx: u32) -> bool {
    val, ok := strconv.parse_f64(string(trimmed))
    if !ok do return false
    
    if val == 0.0 && eng.config.zero_numerics_as_null {
        array_writer_write_null(writer, idx)
    } else {
        if type_code == .Float {
            array_writer_write_float(writer, idx, f32(val))
        } else {
            array_writer_write_double(writer, idx, val)
        }
    }
    return true
}

// Parses and writes decimal array elements.
//
// Parameters:
//   eng: Pointer to the active EngineInstance.
//   trimmed: Cleaned array element slice.
//   field_def: Pointer to the decimal array element definition.
//   writer: UnsafeArrayWriter pointer.
//   idx: Target index.
//
// Returns:
//   ok: True if successfully parsed and written.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
parse_and_write_array_decimal :: proc(eng: ^engine.EngineInstance, trimmed: []u8, field_def: ^bp.FieldDefinition, writer: ^UnsafeArrayWriter, idx: u32) -> bool {
    val, ok := decimal.parse_decimal_fast(trimmed, int(field_def.precision), int(field_def.scale), int(eng.config.decimal_rounding_mode))
    if !ok do return false
    
    if val == 0 && eng.config.zero_numerics_as_null {
        array_writer_write_null(writer, idx)
    } else {
        if field_def.precision <= 18 {
            array_writer_write_long(writer, idx, i64(val))
        } else {
            array_writer_write_decimal_large(writer, idx, val)
        }
    }
    return true
}

// Parses and writes structural elements inside arrays.
//
// Parameters:
//   eng: Pointer to active EngineInstance.
//   record: The raw record slice.
//   elem_def: Struct array element definition.
//   array_writer: UnsafeArrayWriter pointer.
//   idx: Target index.
//
// Returns:
//   ok: True if successfully written.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
write_array_struct_element :: proc(
    eng: ^engine.EngineInstance,
    record: []u8,
    elem_def: ^bp.FieldDefinition,
    array_writer: ^UnsafeArrayWriter,
    idx: u32,
) -> bool {
    offset := array_writer.current_var_offset
    nested_buf := array_writer.buffer[offset:]
    nested_writer: UnsafeRowWriter
    row_writer_init(&nested_writer, nested_buf, elem_def.field_count, eng)
    if !write_nested_struct_fields(eng, record, elem_def, &nested_writer) do return false
    nested_size := row_writer_get_size(&nested_writer)
    slot_offset := array_writer.fixed_section_offset + int(idx) * 8
    (transmute(^u64)&array_writer.buffer[slot_offset])^ = (u64(offset) << 32) | u64(u32(nested_size))
    array_writer.current_var_offset += (nested_size + 7) & ~int(7)
    return true
}

// Parses an array element slot from raw record bytes.
//
// Parameters:
//   eng: Pointer to active EngineInstance.
//   record: Raw record input slice.
//   elem_def: Array element definition schema.
//   array_writer: UnsafeArrayWriter pointer.
//   idx: Target element index.
//
// Returns:
//   ok: True if successfully parsed/emitted or null element safely processed.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
parse_array_element :: proc(
    eng: ^engine.EngineInstance,
    record: []u8,
    elem_def: ^bp.FieldDefinition,
    array_writer: ^UnsafeArrayWriter,
    idx: u32,
) -> (ok: bool) {
    start := int(elem_def.offset)
    length := int(elem_def.length)
    if start + length > len(record) {
        array_writer_write_null(array_writer, idx)
        return true
    }
    trimmed := trim_space_bytes(record[start : start + length])
    if is_field_null(eng, trimmed) {
        array_writer_write_null(array_writer, idx)
        return true
    }
    
    switch elem_def.type_code {
    case .String:
        array_writer_write_string(array_writer, idx, trimmed, u8(eng.config.encoding))
    case .Boolean:
        is_true := evaluate_boolean(trimmed, elem_def)
        array_writer_write_boolean(array_writer, idx, is_true)
    case .Byte, .Short, .Int, .Long, .Date, .Timestamp:
        if !parse_and_write_array_numeric(eng, trimmed, elem_def.type_code, array_writer, idx) do return false
    case .Double, .Float:
        if !parse_and_write_array_float_double(eng, trimmed, elem_def.type_code, array_writer, idx) do return false
    case .Decimal:
        if !parse_and_write_array_decimal(eng, trimmed, elem_def, array_writer, idx) do return false
    case .Struct:
        if !write_array_struct_element(eng, record, elem_def, array_writer, idx) do return false
    case .Array:
        return false
    }
    return true
}
