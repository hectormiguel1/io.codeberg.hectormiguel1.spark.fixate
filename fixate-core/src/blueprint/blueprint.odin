package blueprint

FieldType :: enum u8 {
    String = 0,
    Int = 1,
    Long = 2,
    Struct = 3,
    Array = 4,
    Decimal = 5,
    Boolean = 6,
    Double = 7,
    Float = 8,
    Short = 9,
    Byte = 10,
    Date = 11,
    Timestamp = 12,
}

FieldDefinition :: struct {
    type_code:      FieldType,
    precision:      u8,
    scale:          u8,
    _padding:       u8,
    offset:         u32,
    length:         u32,
    nested_fields:  [^]FieldDefinition,
    field_count:    u32,
    array_element:  ^FieldDefinition,
    array_count:    u32,
    true_value_ptr: [^]u8,
    true_value_len: u32,
    null_value_ptr: [^]u8,
    null_value_len: u32,
    format_ptr:     [^]u8,
    format_len:     u32,
}

// Compile-time layout assertion: Scala FieldDefinitionLayout must match this.
#assert(size_of(FieldDefinition) == 96)

get_array_element_size :: proc(def: ^FieldDefinition) -> int {
    if def == nil {
        return 8
    }
    switch def.type_code {
    case .Int:
        return 4
    case .Long:
        return 8
    case .String:
        return 8
    case .Struct:
        return 8
    case .Array:
        return 8
    case .Boolean:
        return 1
    case .Double:
        return 8
    case .Float:
        return 4
    case .Short:
        return 2
    case .Byte:
        return 1
    case .Date:
        return 4
    case .Timestamp:
        return 8
    case .Decimal:
        return 8
    }
    return 8
}

calculate_struct_max_size :: proc(def: ^FieldDefinition) -> int {
    null_bitset_size := int((def.field_count + 63) / 64) * 8
    fixed_section_size := int(def.field_count) * 8
    var_section_size := 0
    for i in 0..<def.field_count {
        child := &def.nested_fields[i]
        if child.type_code == .String {
            var_section_size += (int(child.length) + 7) & ~int(7)
        } else if child.type_code == .Struct || child.type_code == .Array {
            nested_size := calculate_max_row_size(child)
            var_section_size += (nested_size + 7) & ~int(7)
        }
    }
    return null_bitset_size + fixed_section_size + var_section_size
}

calculate_array_max_size :: proc(def: ^FieldDefinition) -> int {
    null_bitset_size := int((def.array_count + 63) / 64) * 8
    elem_size := get_array_element_size(def.array_element)
    fixed_section_size := int(def.array_count) * elem_size
    var_section_size := 0
    elem := def.array_element
    if elem != nil {
        if elem.type_code == .String {
            padded_len := (int(elem.length) + 7) & ~int(7)
            var_section_size += padded_len * int(def.array_count)
        } else if elem.type_code == .Struct || elem.type_code == .Array {
            nested_size := calculate_max_row_size(elem)
            padded_len := (nested_size + 7) & ~int(7)
            var_section_size += padded_len * int(def.array_count)
        }
    }
    return 8 + null_bitset_size + fixed_section_size + var_section_size
}

calculate_max_row_size :: proc(def: ^FieldDefinition) -> int {
    if def.type_code == .Struct {
        return calculate_struct_max_size(def)
    } else if def.type_code == .Array {
        return calculate_array_max_size(def)
    }
    return 0
}

FilterType :: enum u8 {
    EqualTo = 0,
    LessThan = 1,
    LessThanOrEqual = 2,
    GreaterThan = 3,
    GreaterThanOrEqual = 4,
}

FilterDefinition :: struct {
    field_idx:      i32,
    type_code:      FieldType,
    op:             FilterType,
    val_int:        i32,
    val_long:       i64,
    val_str_ptr:    [^]u8,
    val_str_len:    i32,
    // Self-describing source location (resolved from the ORIGINAL schema) so filters
    // work even when the column is pruned from the output/blueprint.
    src_offset:     u32,
    src_length:     u32,
}
#assert(size_of(FilterDefinition) == 48)
