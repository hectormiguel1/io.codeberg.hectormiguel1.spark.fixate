package fixate

import "core:mem"

// FieldDefinition defines a recursive tree layout for columns, nested structs, and arrays.
FieldDefinition :: struct {
    type_code:      u8,                 // 0=String, 1=Int, 2=Long, 3=Struct, 4=Array, 5=Decimal, 6=Boolean
    precision:      u8,                 // Decimal precision
    scale:          u8,                 // Decimal scale
    _padding:       u8,                 // Remaining padding byte
    offset:         u32,                // Offset of this field in the parent record
    length:         u32,                // Length of this field in the parent record
    nested_fields:  [^]FieldDefinition, // Child fields for Struct types
    field_count:    u32,                // Number of child fields for Struct types
    array_element:  ^FieldDefinition,   // Element definition for Array types
    array_count:    u32,                // Fixed size of the array for Array types
    true_value_ptr: [^]u8,              // Pointer to custom "true" string value representation
    true_value_len: u32,                // Length of custom "true" string value
}

// Recursively copies a FieldDefinition structure deep tree.
deep_copy_field_def :: proc(dst: ^FieldDefinition, src: ^FieldDefinition) {
    if src == nil {
        return
    }
    dst.type_code = src.type_code
    dst.precision = src.precision
    dst.scale = src.scale
    dst.offset = src.offset
    dst.length = src.length
    dst.field_count = src.field_count
    dst.array_count = src.array_count
    dst.true_value_len = src.true_value_len
    
    if src.true_value_len > 0 && src.true_value_ptr != nil {
        true_val := make([]u8, src.true_value_len)
        mem.copy(raw_data(true_val), src.true_value_ptr, int(src.true_value_len))
        dst.true_value_ptr = transmute([^]u8)raw_data(true_val)
    } else {
        dst.true_value_ptr = nil
    }
    
    if src.field_count > 0 && src.nested_fields != nil {
        nested := make([]FieldDefinition, src.field_count)
        for i in 0..<src.field_count {
            deep_copy_field_def(&nested[i], &src.nested_fields[i])
        }
        dst.nested_fields = transmute([^]FieldDefinition)raw_data(nested)
    } else {
        dst.nested_fields = nil
    }
    
    if src.array_element != nil {
        elem := new(FieldDefinition)
        deep_copy_field_def(elem, src.array_element)
        dst.array_element = elem
    } else {
        dst.array_element = nil
    }
}

// Recursively frees all memory allocations in a FieldDefinition structure tree.
free_field_def :: proc(def: ^FieldDefinition) {
    if def.field_count > 0 && def.nested_fields != nil {
        nested_slice := (transmute([^]FieldDefinition)def.nested_fields)[:def.field_count]
        for i in 0..<def.field_count {
            free_field_def(&nested_slice[i])
        }
        delete(nested_slice)
        def.nested_fields = nil
    }
    if def.array_element != nil {
        free_field_def(def.array_element)
        free(def.array_element)
        def.array_element = nil
    }
    if def.true_value_len > 0 && def.true_value_ptr != nil {
        true_val_slice := def.true_value_ptr[:def.true_value_len]
        delete(true_val_slice)
        def.true_value_ptr = nil
    }
}

// Returns the native byte size of an array's element in the fixed-width section.
get_array_element_size :: proc(def: ^FieldDefinition) -> int {
    if def == nil {
        return 8
    }
    switch def.type_code {
    case 1: // Int
        return 4
    case 2: // Long
        return 8
    case 0: // String
        return 8
    case 3: // Struct
        return 8
    case 4: // Array
        return 8
    case 6: // Boolean (1 byte in Spark's UnsafeArrayData)
        return 1
    }
    return 8
}

// Calculates the maximum memory size for a row based on recursive field definitions.
calculate_max_row_size :: proc(def: ^FieldDefinition) -> int {
    if def.type_code == 3 { // Struct
        null_bitset_size := int((def.field_count + 63) / 64) * 8
        fixed_section_size := int(def.field_count) * 8
        var_section_size := 0
        for i in 0..<def.field_count {
            child := &def.nested_fields[i]
            if child.type_code == 0 { // String
                padded_len := (int(child.length) + 7) & ~int(7)
                var_section_size += padded_len
            } else if child.type_code == 3 || child.type_code == 4 { // Struct or Array
                nested_size := calculate_max_row_size(child)
                padded_len := (nested_size + 7) & ~int(7)
                var_section_size += padded_len
            }
        }
        return null_bitset_size + fixed_section_size + var_section_size
    } else if def.type_code == 4 { // Array
        null_bitset_size := int((def.array_count + 63) / 64) * 8
        elem_size := get_array_element_size(def.array_element)
        fixed_section_size := int(def.array_count) * elem_size
        var_section_size := 0
        elem := def.array_element
        if elem != nil {
            if elem.type_code == 0 { // String
                padded_len := (int(elem.length) + 7) & ~int(7)
                var_section_size += padded_len * int(def.array_count)
            } else if elem.type_code == 3 || elem.type_code == 4 {
                nested_size := calculate_max_row_size(elem)
                padded_len := (nested_size + 7) & ~int(7)
                var_section_size += padded_len * int(def.array_count)
            }
        }
        return 8 + null_bitset_size + fixed_section_size + var_section_size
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
    type_code:      u8,
    op:             FilterType,
    val_int:        i32,
    val_long:       i64,
    val_str_ptr:    [^]u8,
    val_str_len:    i32,
}

