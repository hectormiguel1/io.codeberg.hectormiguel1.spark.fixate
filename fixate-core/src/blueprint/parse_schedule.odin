package blueprint

import "core:mem"
import dt "../datetime"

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
// Layout is hot/cold split for cache density on the parse hot loop: the scalar fields read
// for every field (type_code, src_offset, src_length, dst_field, precision, scale) plus the
// container indices (nested_start/count, array_count/element_len) form a tight 32-byte head,
// and the cold pointers (true/null/format) with their lengths follow. This is an internal
// layout; all access is by field name so the reorder is transparent — only the
// #assert(size_of) below pins it (the struct is engine-internal, NOT an FFI/ABI struct).
// Hot flag bits packed into the first cache line of ParseInstruction (offset 3, the byte
// formerly named _padding). They mirror presence of the cold-tail length fields so the hot
// per-field path can test a single byte in the already-loaded head instead of reading
// null_value_len/format_len/true_value_len, which live in the second cache line (offsets
// 64/68/72) and otherwise force a second line fetch on every field.
ParseInstFlag :: enum u8 {
    HasNullSentinel, // null_value_len > 0
    HasFormat,       // format_len > 0
    HasTrueValue,    // true_value_len > 0
}
ParseInstFlags :: bit_set[ParseInstFlag; u8]

ParseInstruction :: struct {
    // --- hot head (read on every field) ---
    type_code:         FieldType,
    precision:         u8,
    scale:             u8,
    flags:             ParseInstFlags,
    src_offset:        u32,
    src_length:        u32,
    dst_field:         u32,
    nested_start:      u32,
    nested_count:      u32,
    array_count:       u32,
    array_element_len: u32,
    // --- cold tail (pointers grouped first for 8-byte alignment, then their lengths) ---
    true_value_ptr:    [^]u8,
    null_value_ptr:    [^]u8,
    format_ptr:        [^]u8,
    // Precompiled date/timestamp format program (Date/Timestamp columns with a format).
    // nil when there is no format; built once in build_parse_schedule so the hot path
    // never re-walks the format bytes. format_ptr/format_len are retained for the
    // low-frequency filter/aggregate paths that compile on the fly.
    dt_program:        ^dt.FormatProgram,
    true_value_len:    u32,
    null_value_len:    u32,
    format_len:        u32,
    // --- precomputed-at-schedule-build constants (cold tail) ---
    // For Array instructions: the per-element fixed-slot size (Int/Float/Date=4, Short=2,
    // Byte/Boolean=1, everything else 8) and the array's null-bitset size in bytes
    // (((array_count+63)/64)*8). Both are schema-invariant, so write_nested_array_flat reads
    // them directly instead of re-deriving the elem_size switch and the bitset divide per call.
    // For Struct instructions: the nested row's null_bitset_size and initial_var_offset
    // (the same values row_writer_init would derive from nested_count), so write_nested_struct_flat
    // can seed its writer without the per-call divide/multiply. Zero for scalar instructions.
    elem_size:            u32,
    nested_null_bitset:   u32,
    nested_var_offset:    u32,
}

// Pin the hot/cold layout so an accidental field reorder/add is caught at compile time.
// The 76-byte head+cold body had 4 bytes of tail padding; the three precomputed-constant
// u32s (elem_size, nested_null_bitset, nested_var_offset) take that slot and grow the
// struct to a still-8-aligned 88 bytes.
#assert(size_of(ParseInstruction) == 88)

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
    allocator: mem.Allocator,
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

    // Pack hot presence flags into the first-cache-line flags byte so the per-field hot
    // path never has to read the cold-tail *_len fields just to test for zero.
    flags: ParseInstFlags
    if def.null_value_len > 0 do flags += {.HasNullSentinel}
    if def.format_len > 0     do flags += {.HasFormat}
    if def.true_value_len > 0 do flags += {.HasTrueValue}
    inst.flags = flags

    // Precompile the date/timestamp format once for Date/Timestamp columns that carry one,
    // so the per-value parse consumes the flat op program instead of re-walking the bytes.
    if (def.type_code == .Date || def.type_code == .Timestamp) && def.format_len > 0 {
        prog_storage := new(dt.FormatProgram, allocator)
        prog, prog_ok := dt.compile_format(def.format_ptr[:def.format_len], allocator)
        if prog_ok {
            prog_storage^ = prog
            inst.dt_program = prog_storage
        }
    }

    #partial switch def.type_code {
    case .Struct:
        inst.nested_start = u32(next_free_idx^)
        inst.nested_count = def.field_count
        // Precompute the nested row's null-bitset size and initial var offset (identical to
        // what row_writer_init derives from field_count) so write_nested_struct_flat avoids the
        // per-call divide/multiply for nested structs (which miss row_writer_init's fast path).
        nbs := u32((def.field_count + 63) / 64) * 8
        inst.nested_null_bitset = nbs
        inst.nested_var_offset = nbs + def.field_count * 8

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
                allocator,
            )
        }

    case .Array:
        inst.array_count = def.array_count
        // Precompute the array's null-bitset size (schema-invariant) so write_nested_array_flat
        // reads it instead of recomputing ((array_count+63)/64)*8 per call.
        inst.nested_null_bitset = u32((def.array_count + 63) / 64) * 8
        if def.array_element != nil {
            inst.array_element_len = def.array_element.length
            inst.nested_start = u32(next_free_idx^)
            inst.nested_count = def.array_count
            // Precompute the per-element fixed-slot size from the element type (mirrors the
            // switch formerly run per call in write_nested_array_flat). Default 8.
            #partial switch def.array_element.type_code {
            case .Int, .Float, .Date: inst.elem_size = 4
            case .Short:              inst.elem_size = 2
            case .Byte, .Boolean:     inst.elem_size = 1
            case:                     inst.elem_size = 8
            }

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
                    allocator,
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
            allocator,
        )
    }
    
    schedule.instructions = insts
    schedule.top_level_start = 0
    schedule.top_level_count = def.field_count
    return schedule, true
}
