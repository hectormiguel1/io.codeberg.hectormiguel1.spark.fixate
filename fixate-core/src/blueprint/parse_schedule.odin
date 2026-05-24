package blueprint

import "core:mem"

// Represents a single, flattened parse instruction for a field.
//
// Fields:
//   type_code: The data type code of the field.
//   precision: Numeric precision (for decimals).
//   scale: Numeric scale (for decimals).
//   src_offset: The absolute byte offset in the source record.
//   src_length: The byte length of the field in the source record.
//   dst_field: The destination field index in the row writer (or element index in array).
//   true_value_ptr: Pointer to custom boolean true value.
//   true_value_len: Length of custom boolean true value.
//   null_value_ptr: Pointer to per-column null sentinel string.
//   null_value_len: Length of per-column null sentinel string.
//   format_ptr: Pointer to date/timestamp format string.
//   format_len: Length of date/timestamp format string.
//   nested_start: Start index of child instructions in the schedule array.
//   nested_count: Number of child instructions.
//   array_count: Number of elements (for arrays).
//   array_element_len: Byte length of each element (for arrays).
ParseInstruction :: struct {
    type_code:         FieldType,
    precision:         u8,
    scale:             u8,
    _padding:          u8,
    src_offset:        u32,
    src_length:        u32,
    dst_field:         u32,
    true_value_ptr:    [^]u8,
    true_value_len:    u32,
    null_value_ptr:    [^]u8,
    null_value_len:    u32,
    format_ptr:        [^]u8,
    format_len:        u32,
    nested_start:      u32,
    nested_count:      u32,
    array_count:       u32,
    array_element_len: u32,
}

// Represents the compiled flat parse schedule.
ParseSchedule :: struct {
    instructions:    []ParseInstruction,
    top_level_start: u32,
    top_level_count: u32,
}

// Recursively counts the total number of flat ParseInstruction entries needed to
// represent a field: 1 for a scalar, 1 + sum of children for a Struct, and
// 1 + array_count * per-element count for an Array.
//
// Parameters:
//   def: The FieldDefinition to count (nil counts as 0).
//
// Returns:
//   The number of instructions the field expands to in the flat schedule.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
count_field_instructions :: proc(def: ^FieldDefinition) -> int {
    if def == nil do return 0
    
    #partial switch def.type_code {
    case .Struct:
        count := 1
        for i in 0..<def.field_count {
            child := &def.nested_fields[i]
            count += count_field_instructions(child)
        }
        return count
    case .Array:
        count := 1
        if def.array_element != nil {
            elem_count := count_field_instructions(def.array_element)
            count += int(def.array_count) * elem_count
        }
        return count
    case:
        return 1
    }
}

// Recursively flattens one FieldDefinition (and its descendants) into the pre-sized
// instruction array. The node's own instruction is written at write_idx with absolute
// src_offset (parent_offset + def.offset); children are appended at next_free_idx, which
// is advanced as space is reserved so the whole tree packs into a single contiguous array.
//
// Parameters:
//   def: The FieldDefinition to flatten.
//   parent_offset: Absolute byte offset of the parent within the record.
//   dst_field: Destination field index (or array element index) for this node.
//   instructions: The destination instruction array (sized by count_field_instructions).
//   write_idx: Index in instructions where this node's instruction is written.
//   next_free_idx: Cursor (in/out) into instructions for appending children.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory; it writes into a caller-owned slice.
populate_field_instructions :: proc(
    def: ^FieldDefinition,
    parent_offset: u32,
    dst_field: u32,
    instructions: []ParseInstruction,
    write_idx: int,
    next_free_idx: ^int,
) {
    inst := &instructions[write_idx]
    inst.type_code = def.type_code
    inst.precision = def.precision
    inst.scale = def.scale
    inst.src_offset = parent_offset + def.offset
    inst.src_length = def.length
    inst.dst_field = dst_field
    inst.true_value_ptr = def.true_value_ptr
    inst.true_value_len = def.true_value_len
    inst.null_value_ptr = def.null_value_ptr
    inst.null_value_len = def.null_value_len
    inst.format_ptr = def.format_ptr
    inst.format_len = def.format_len
    
    #partial switch def.type_code {
    case .Struct:
        inst.nested_start = u32(next_free_idx^)
        inst.nested_count = def.field_count
        
        child_start_idx := next_free_idx^
        next_free_idx^ += int(def.field_count)
        
        for i in 0..<def.field_count {
            child := &def.nested_fields[i]
            populate_field_instructions(
                child,
                inst.src_offset,
                u32(i),
                instructions,
                child_start_idx + int(i),
                next_free_idx,
            )
        }
        
    case .Array:
        inst.array_count = def.array_count
        if def.array_element != nil {
            inst.array_element_len = def.array_element.length
            inst.nested_start = u32(next_free_idx^)
            inst.nested_count = def.array_count
            
            elem_start_idx := next_free_idx^
            next_free_idx^ += int(def.array_count)
            
            for i in 0..<def.array_count {
                elem_offset := inst.src_offset + u32(i) * def.array_element.length
                populate_field_instructions(
                    def.array_element,
                    elem_offset,
                    u32(i),
                    instructions,
                    elem_start_idx + int(i),
                    next_free_idx,
                )
            }
        }
    }
}

// Builds a flat ParseSchedule from a top-level Struct FieldDefinition. The top-level
// fields occupy instruction indices 0..field_count, with their nested instructions packed
// after them, so the hot parse loop can iterate top-level columns by index without tree walks.
//
// Parameters:
//   def: The top-level Struct FieldDefinition (must be a Struct).
//   allocator: Allocator for the instruction array (the engine arena).
//
// Returns:
//   schedule: The compiled flat schedule (empty instructions if the struct has no fields).
//   ok: False if def is nil or not a Struct.
//
// Allocator behavior:
//   Allocates the instruction array via the supplied allocator.
build_parse_schedule :: proc(def: ^FieldDefinition, allocator: mem.Allocator) -> (schedule: ParseSchedule, ok: bool) {
    if def == nil || def.type_code != .Struct do return {}, false
    
    total_instructions := 0
    for i in 0..<def.field_count {
        child := &def.nested_fields[i]
        total_instructions += count_field_instructions(child)
    }
    
    if total_instructions == 0 do return {}, true
    
    insts := make([]ParseInstruction, total_instructions, allocator)
    
    next_free_idx := int(def.field_count)
    for i in 0..<def.field_count {
        child := &def.nested_fields[i]
        populate_field_instructions(
            child,
            0,
            u32(i),
            insts,
            int(i),
            &next_free_idx,
        )
    }
    
    schedule.instructions = insts
    schedule.top_level_start = 0
    schedule.top_level_count = def.field_count
    return schedule, true
}
