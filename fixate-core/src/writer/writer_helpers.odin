package writer

import "core:mem"
import bp "../blueprint"
import "../engine"

// Commits the finalized output slot in the row buffer.
//
// Parameters:
//   eng: Pointer to the active EngineInstance.
//   row_buf: Row byte buffer.
//   writer: UnsafeRowWriter pointer.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
commit_output_slot :: proc(
    eng: ^engine.EngineInstance,
    row_buf: []u8,
    writer: ^UnsafeRowWriter,
) {
    eng.last_row_size = i32(row_writer_get_size(writer))
    eng.row_ready = true
}

// Helper to write all nested fields within a structure.
//
// Parameters:
//   eng: Pointer to active EngineInstance.
//   record: The raw record slice.
//   field_def: Pointer to struct FieldDefinition.
//   nested_writer: UnsafeRowWriter pointer.
//
// Returns:
//   ok: True if all fields parsed and written successfully.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
write_nested_struct_fields :: proc(
    eng: ^engine.EngineInstance,
    record: []u8,
    field_def: ^bp.FieldDefinition,
    nested_writer: ^UnsafeRowWriter,
) -> bool {
    for i in 0..<field_def.field_count {
        child := &field_def.nested_fields[i]
        child_def := child^
        child_def.offset = field_def.offset + child.offset
        if !parse_recursive_field(eng, record, &child_def, nested_writer, i) {
            return false
        }
    }
    return true
}

// Writes a nested struct field to a parent row.
//
// Parameters:
//   eng: Pointer to active EngineInstance.
//   record: The raw record slice.
//   field_def: Struct FieldDefinition schema.
//   parent_writer: Parent UnsafeRowWriter pointer.
//   field_idx: Index of field in parent.
//
// Returns:
//   ok: True if successfully written.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
write_nested_struct :: proc(
    eng: ^engine.EngineInstance,
    record: []u8,
    field_def: ^bp.FieldDefinition,
    parent_writer: ^UnsafeRowWriter,
    field_idx: u32,
) -> (ok: bool) {
    offset := parent_writer.current_var_offset
    nested_buf := parent_writer.buffer[offset:]
    nested_writer: UnsafeRowWriter
    row_writer_init(&nested_writer, nested_buf, field_def.field_count, eng)
    
    if !write_nested_struct_fields(eng, record, field_def, &nested_writer) {
        return false
    }
    
    nested_size := row_writer_get_size(&nested_writer)
    row_writer_clear_null(parent_writer, field_idx)
    slot_offset := parent_writer.null_bitset_size + int(field_idx) * 8
    (transmute(^u64)&parent_writer.buffer[slot_offset])^ = (u64(offset) << 32) | u64(u32(nested_size))
    
    parent_writer.current_var_offset += (nested_size + 7) & ~int(7)
    return true
}

// Helper to write all elements within a nested array.
//
// Parameters:
//   eng: Pointer to active EngineInstance.
//   record: Raw record slice.
//   field_def: Array FieldDefinition schema.
//   array_writer: UnsafeArrayWriter pointer.
//
// Returns:
//   ok: True if all elements parsed and written successfully.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
write_nested_array_elements :: proc(
    eng: ^engine.EngineInstance,
    record: []u8,
    field_def: ^bp.FieldDefinition,
    array_writer: ^UnsafeArrayWriter,
) -> bool {
    for i in 0..<field_def.array_count {
        elem_def := field_def.array_element^
        elem_def.offset = field_def.offset + i * field_def.array_element.length
        if !parse_array_element(eng, record, &elem_def, array_writer, i) {
            return false
        }
    }
    return true
}

// Initializes the unsafe array writer metadata.
//
// Parameters:
//   array_buf: Target byte buffer slice.
//   num_elements: Number of elements in the array.
//   null_bitset_size: Size of the null bitset.
//   fixed_section_size: Size of the fixed section.
//   header_fixed_size: Size of header plus fixed section.
//   array_writer: UnsafeArrayWriter pointer to initialize.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
write_nested_array_init :: proc(
    array_buf: []u8,
    num_elements: u32,
    null_bitset_size, fixed_section_size, header_fixed_size: int,
    array_writer: ^UnsafeArrayWriter,
) {
    (transmute(^u64)&array_buf[0])^ = u64(num_elements)
    mem.zero(raw_data(array_buf[8:]), null_bitset_size + fixed_section_size)
    array_writer.buffer = array_buf
    array_writer.num_elements = num_elements
    array_writer.null_bitset_offset = 8
    array_writer.fixed_section_offset = 8 + null_bitset_size
    array_writer.current_var_offset = header_fixed_size
}

// Writes a nested array field to a parent row.
//
// Parameters:
//   eng: Pointer to active EngineInstance.
//   record: The raw record slice.
//   field_def: Array FieldDefinition schema.
//   parent_writer: Parent UnsafeRowWriter pointer.
//   field_idx: Index of field in parent.
//
// Returns:
//   ok: True if successfully written.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
write_nested_array :: proc(
    eng: ^engine.EngineInstance,
    record: []u8,
    field_def: ^bp.FieldDefinition,
    parent_writer: ^UnsafeRowWriter,
    field_idx: u32,
) -> (ok: bool) {
    offset := parent_writer.current_var_offset
    array_buf := parent_writer.buffer[offset:]
    num_elements := field_def.array_count
    null_bitset_size := int((num_elements + 63) / 64) * 8
    elem_size := bp.get_array_element_size(field_def.array_element)
    fixed_section_size := int(num_elements) * elem_size
    header_fixed_size := 8 + null_bitset_size + fixed_section_size
    if len(array_buf) < header_fixed_size do return false
    
    array_writer: UnsafeArrayWriter
    write_nested_array_init(array_buf, num_elements, null_bitset_size, fixed_section_size, header_fixed_size, &array_writer)
    if !write_nested_array_elements(eng, record, field_def, &array_writer) do return false
    
    array_size := array_writer.current_var_offset
    row_writer_clear_null(parent_writer, field_idx)
    slot_offset := parent_writer.null_bitset_size + int(field_idx) * 8
    (transmute(^u64)&parent_writer.buffer[slot_offset])^ = (u64(offset) << 32) | u64(u32(array_size))
    
    parent_writer.current_var_offset += (array_size + 7) & ~int(7)
    return true
}
