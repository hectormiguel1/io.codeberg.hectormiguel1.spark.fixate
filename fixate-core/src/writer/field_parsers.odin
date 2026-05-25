package writer

import "core:mem"
import bp "../blueprint"
import "../engine"

// Checks whether a trimmed byte slice matches null sentinel conditions.
//
// Parameters:
//   eng: Pointer to the active EngineInstance.
//   trimmed: Trimmed slice of record field bytes.
//
// Returns:
//   is_null: True if the field is considered null.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
is_field_null :: #force_inline proc(eng: ^engine.EngineInstance, trimmed: []u8) -> bool {
    if eng.config.blank_as_null && len(trimmed) == 0 {
        return true
    }
    if eng.config.null_guard_len > 0 {
        guard_bytes := eng.null_guard_slice
        if mem.compare(trimmed, guard_bytes) == 0 {
            return true
        }
    }
    return false
}

// trim_and_check_null is the shared scalar prologue for the flat row and array element
// parsers: it trims the source field bytes and applies the global null rules (skipped
// entirely when eng.has_null_rules is false) and the per-column null sentinel. The caller
// owns the actual null write (row writer vs array writer differ), so this returns only the
// trimmed slice and whether the field is null. Factoring it keeps the two hot paths in lock
// step (the SWAR trim and the has_null_rules hoist both apply to arrays too).
trim_and_check_null :: #force_inline proc(eng: ^engine.EngineInstance, field: []u8, inst: ^bp.ParseInstruction) -> (trimmed: []u8, is_null: bool) {
    trimmed = trim_space_bytes(field)
    if eng.has_null_rules && is_field_null(eng, trimmed) {
        return trimmed, true
    }
    // Per-column sentinel: gated on a schema-level bool (false for the common no-sentinel
    // schema, eliding the per-field flag read), then a first-cache-line flag bit instead of
    // the cold-tail null_value_len field.
    if eng.has_per_col_sentinels && .HasNullSentinel in inst.flags &&
       mem.compare(trimmed, inst.null_value_ptr[:inst.null_value_len]) == 0 {
        return trimmed, true
    }
    return trimmed, false
}

// Validates whether parsed integer fits inside target type bounds.
//
// Parameters:
//   val: Parsed 64-bit integer.
//   type_code: The field type code.
//
// Returns:
//   in_bounds: True if valid.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
check_numeric_bounds :: proc(val: i64, type_code: bp.FieldType) -> bool {
    #partial switch type_code {
    case .Byte:
        return val >= -128 && val <= 127
    case .Short:
        return val >= -32768 && val <= 32767
    case .Int, .Date:
        return val >= -2147483648 && val <= 2147483647
    case .Long, .Timestamp:
        return true
    case:
        return false
    }
}

// Parses trimmed bytes to boolean value based on schema rules.
//
// Parameters:
//   trimmed: Cleaned input byte slice.
//   field_def: Pointer to the field definition.
//
// Returns:
//   val: Parsed boolean value.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
evaluate_boolean :: proc(trimmed: []u8, field_def: ^bp.FieldDefinition) -> bool {
    if field_def.true_value_len > 0 && field_def.true_value_ptr != nil {
        true_bytes := field_def.true_value_ptr[:field_def.true_value_len]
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

// Dispatches a validated 64-bit integer to the corresponding writer.
//
// Parameters:
//   writer: UnsafeRowWriter pointer.
//   field_idx: Target field index in row.
//   val: Parsed numeric value.
//   type_code: Target type code.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
write_numeric_value :: proc(writer: ^UnsafeRowWriter, field_idx: u32, val: i64, type_code: bp.FieldType) {
    #partial switch type_code {
    case .Byte:
        row_writer_write_byte(writer, field_idx, u8(val))
    case .Short:
        row_writer_write_short(writer, field_idx, i16(val))
    case .Int, .Date:
        row_writer_write_int(writer, field_idx, i32(val))
    case .Long, .Timestamp:
        row_writer_write_long(writer, field_idx, val)
    }
}

// Parses and writes integer-backed numeric values.
//
// Parameters:
//   eng: Pointer to the active EngineInstance.
//   trimmed: Cleaned field slice.
//   type_code: Target type code.
//   writer: UnsafeRowWriter pointer.
//   field_idx: Target field index in row.
//
// Returns:
//   ok: True if successfully parsed and written.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
parse_and_write_numeric :: proc(eng: ^engine.EngineInstance, trimmed: []u8, type_code: bp.FieldType, writer: ^UnsafeRowWriter, field_idx: u32) -> bool {
    val, ok := eng.dispatch.parse_long(trimmed)
    if !ok || !check_numeric_bounds(val, type_code) do return false
    
    if val == 0 && eng.config.zero_numerics_as_null {
        row_writer_write_null(writer, field_idx)
    } else {
        write_numeric_value(writer, field_idx, val, type_code)
    }
    return true
}

// Parses and writes floating-point values.
//
// Parameters:
//   eng: Pointer to active EngineInstance.
//   trimmed: Cleaned field slice.
//   type_code: Float or Double.
//   writer: UnsafeRowWriter pointer.
//   field_idx: Target field index in row.
//
// Returns:
//   ok: True if successfully parsed and written.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
parse_and_write_float_double :: proc(eng: ^engine.EngineInstance, trimmed: []u8, type_code: bp.FieldType, writer: ^UnsafeRowWriter, field_idx: u32) -> bool {
    val, ok := eng.dispatch.parse_f64(trimmed)
    if !ok do return false

    if val == 0.0 && eng.config.zero_numerics_as_null {
        row_writer_write_null(writer, field_idx)
    } else {
        if type_code == .Float {
            row_writer_write_float(writer, field_idx, f32(val))
        } else {
            row_writer_write_double(writer, field_idx, val)
        }
    }
    return true
}

// Parses and writes decimal values.
//
// Parameters:
//   eng: Pointer to active EngineInstance.
//   trimmed: Cleaned field slice.
//   field_def: Pointer to the decimal field definition.
//   writer: UnsafeRowWriter pointer.
//   field_idx: Target field index in row.
//
// Returns:
//   ok: True if successfully parsed and written.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
parse_and_write_decimal :: proc(eng: ^engine.EngineInstance, trimmed: []u8, field_def: ^bp.FieldDefinition, writer: ^UnsafeRowWriter, field_idx: u32) -> bool {
    val, ok := eng.dispatch.parse_decimal(trimmed, int(field_def.precision), int(field_def.scale), int(eng.config.decimal_rounding_mode))
    if !ok do return false
    
    if val == 0 && eng.config.zero_numerics_as_null {
        row_writer_write_null(writer, field_idx)
    } else {
        if field_def.precision <= 18 {
            row_writer_write_long(writer, field_idx, i64(val))
        } else {
            row_writer_write_decimal_large(writer, field_idx, val)
        }
    }
    return true
}

// Extracts and checks bounds for a raw record field.
//
// Parameters:
//   eng: Pointer to the active EngineInstance.
//   record: The raw record slice.
//   field_def: The field definition.
//   writer: UnsafeRowWriter pointer.
//   field_idx: Target field index.
//
// Returns:
//   trimmed: The trimmed slice if successful.
//   is_null: True if the field evaluated to null.
//   ok: True if bounds check succeeded.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
get_trimmed_field :: proc(
    eng: ^engine.EngineInstance,
    record: []u8,
    field_def: ^bp.FieldDefinition,
    writer: ^UnsafeRowWriter,
    field_idx: u32,
) -> (trimmed: []u8, is_null: bool, ok: bool) {
    start := int(field_def.offset)
    length := int(field_def.length)
    if field_def.type_code != .Struct && field_def.type_code != .Array {
        if start + length > len(record) {
            row_writer_write_null(writer, field_idx)
            return nil, true, true
        }
        trimmed = trim_space_bytes(record[start : start + length])
        if is_field_null(eng, trimmed) {
            row_writer_write_null(writer, field_idx)
            return nil, true, true
        }
    } else {
        if start > len(record) {
            row_writer_write_null(writer, field_idx)
            return nil, true, true
        }
    }
    return trimmed, false, true
}

// Entry point for parsing single field (recursive structures handled appropriately).
//
// Parameters:
//   eng: Pointer to active EngineInstance.
//   record: Raw record input slice.
//   field_def: Field schema specification.
//   writer: UnsafeRowWriter pointer.
//   field_idx: Target field index in row.
//
// Returns:
//   ok: True if successfully parsed/emitted or null field safely processed.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
parse_recursive_field :: proc(
    eng: ^engine.EngineInstance,
    record: []u8,
    field_def: ^bp.FieldDefinition,
    writer: ^UnsafeRowWriter,
    field_idx: u32,
) -> (ok: bool) {
    trimmed, is_null, check_ok := get_trimmed_field(eng, record, field_def, writer, field_idx)
    if !check_ok do return false
    if is_null do return true
    
    switch field_def.type_code {
    case .String:
        row_writer_write_string(writer, field_idx, trimmed, u8(eng.config.encoding))
    case .Boolean:
        is_true := evaluate_boolean(trimmed, field_def)
        row_writer_write_boolean(writer, field_idx, is_true)
    case .Byte, .Short, .Int, .Long, .Date, .Timestamp:
        if !parse_and_write_numeric(eng, trimmed, field_def.type_code, writer, field_idx) do return false
    case .Double, .Float:
        if !parse_and_write_float_double(eng, trimmed, field_def.type_code, writer, field_idx) do return false
    case .Decimal:
        if !parse_and_write_decimal(eng, trimmed, field_def, writer, field_idx) do return false
    case .Struct:
        if !write_nested_struct(eng, record, field_def, writer, field_idx) do return false
    case .Array:
        if !write_nested_array(eng, record, field_def, writer, field_idx) do return false
    }
    return true
}
