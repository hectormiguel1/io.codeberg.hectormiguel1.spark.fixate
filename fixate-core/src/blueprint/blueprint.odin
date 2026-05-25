package blueprint

// FieldType enumerates the column data types the engine can parse. The integer
// values are part of the FFI contract: the Scala FixateFieldType object maps
// Spark DataTypes to these exact codes, and FixateAggDef.type_code carries one.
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

// FieldDefinition is the tree-shaped schema node passed in from the Scala caller
// (off-heap, built by FixateSchemaCompiler) describing one column. The flat
// ParseSchedule is derived from this tree; the engine reads it but never mutates it.
//
// Fields:
//   type_code: The column's FieldType.
//   precision: Decimal precision (Decimal columns only).
//   scale: Decimal scale (Decimal columns only).
//   offset: Byte offset of the field within its parent (record or struct).
//   length: Byte length of the field in the source record.
//   nested_fields: Child definitions for a Struct (count = field_count).
//   field_count: Number of nested struct fields.
//   array_element: Element definition for an Array.
//   array_count: Number of fixed array elements.
//   true_value_ptr/true_value_len: Custom boolean "true" literal (Boolean columns).
//   null_value_ptr/null_value_len: Per-column null sentinel string.
//   format_ptr/format_len: Date/Timestamp format string.
//
// The 96-byte size is asserted below and must match the Scala FieldDefinitionLayout.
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

// Returns the byte width of one fixed-section slot for an array element of the
// given definition (8 for nil/variable-width/64-bit types, 4/2/1 for narrower ones).
//
// Parameters:
//   def: The array element FieldDefinition (may be nil).
//
// Returns:
//   The per-element fixed slot size in bytes.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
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

// Computes the worst-case UnsafeRow byte size for a Struct definition: the null
// bitset, the fixed 8-byte-per-field section, and a padded variable section sized
// from each child's max length (strings) or recursive nested size.
//
// Parameters:
//   def: A Struct FieldDefinition.
//
// Returns:
//   The maximum number of bytes the struct's encoded row can occupy.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
calculate_struct_max_size :: proc(def: ^FieldDefinition) -> int {
    null_bitset_size := int((def.field_count + 63) / 64) * 8
    fixed_section_size := int(def.field_count) * 8
    var_section_size := 0
    for i in 0..<def.field_count {
        child := &def.nested_fields[i]
        if child.type_code == .String {
            // FIX-004: reserve the worst-case transcoded size. Latin-1 -> UTF-8 can
            // DOUBLE the byte length (one Latin-1 byte >= 0x80 becomes two UTF-8 bytes),
            // so a String field can need up to 2*length bytes in the var section.
            // Under-reserving caused the batch write path to silently NULL such strings.
            var_section_size += (2 * int(child.length) + 7) & ~int(7)
        } else if child.type_code == .Struct || child.type_code == .Array {
            nested_size := calculate_max_row_size(child)
            var_section_size += (nested_size + 7) & ~int(7)
        }
    }
    return null_bitset_size + fixed_section_size + var_section_size
}

// Computes the worst-case UnsafeArray byte size for an Array definition: the 8-byte
// length header, null bitset, fixed per-element section, and a padded variable section
// sized from the element's max string length or recursive nested size.
//
// Parameters:
//   def: An Array FieldDefinition.
//
// Returns:
//   The maximum number of bytes the array's encoded form can occupy.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
calculate_array_max_size :: proc(def: ^FieldDefinition) -> int {
    null_bitset_size := int((def.array_count + 63) / 64) * 8
    elem_size := get_array_element_size(def.array_element)
    fixed_section_size := int(def.array_count) * elem_size
    var_section_size := 0
    elem := def.array_element
    if elem != nil {
        if elem.type_code == .String {
            // FIX-004: reserve worst-case Latin-1 -> UTF-8 expansion (2x) per element.
            padded_len := (2 * int(elem.length) + 7) & ~int(7)
            var_section_size += padded_len * int(def.array_count)
        } else if elem.type_code == .Struct || elem.type_code == .Array {
            nested_size := calculate_max_row_size(elem)
            padded_len := (nested_size + 7) & ~int(7)
            var_section_size += padded_len * int(def.array_count)
        }
    }
    return 8 + null_bitset_size + fixed_section_size + var_section_size
}

// Returns the worst-case encoded byte size for a Struct or Array definition,
// dispatching to the matching helper; returns 0 for scalar definitions.
//
// Parameters:
//   def: A FieldDefinition (typically the top-level Struct or a nested container).
//
// Returns:
//   The maximum encoded size in bytes, or 0 for scalar types.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
calculate_max_row_size :: proc(def: ^FieldDefinition) -> int {
    if def.type_code == .Struct {
        return calculate_struct_max_size(def)
    } else if def.type_code == .Array {
        return calculate_array_max_size(def)
    }
    return 0
}

// CORRUPT_HEADROOM is the extra raw bytes (beyond the furthest declared field) reserved for
// the _corrupt_record capture in delimited mode, where a record's true length is not fixed by
// record_length. It bounds how much of an over-long / trailing-content line is preserved.
CORRUPT_HEADROOM :: 65536

// calculate_max_field_extent returns the largest offset+length over the top-level scalar
// (non-Struct/Array) children of a Struct definition — i.e. the smallest record length at
// which every top-level fixed field is in-bounds. Mirrors compute_max_required_len (which
// reads the derived ParseSchedule) but works directly off the immutable blueprint so the
// memory-size downcall and the engine compute the same bound. Returns 0 for non-Struct defs.
calculate_max_field_extent :: proc(def: ^FieldDefinition) -> int {
    if def.type_code != .Struct do return 0
    max_len := 0
    for i in 0..<def.field_count {
        c := &def.nested_fields[i]
        if c.type_code == .Struct || c.type_code == .Array do continue
        req := int(c.offset) + int(c.length)
        if req > max_len do max_len = req
    }
    return max_len
}

// calculate_corrupt_reserve returns the worst-case UTF-8 variable-section bytes to reserve in
// the row buffer for the _corrupt_record column (which stores the raw record line), and the
// raw-byte cap the corrupt write is clamped to so the emitted row can never exceed the
// reserved space. _corrupt_record is exempt from length validation (FixateSchemaCompiler), so
// calculate_max_row_size reserves nothing for it; this adds the bound explicitly from the
// KNOWN record length. Both values are 0 when no corrupt column is configured.
//
// Parameters:
//   def: The top-level data-record (Struct) blueprint.
//   record_length: config.record_length (0 = delimited / line-framed).
//   corrupt_field_idx: config.corrupt_field_idx (< 0 = no corrupt column).
//
// Returns:
//   reserve: bytes to add to max_row_size for the corrupt column (2x for Latin-1 -> UTF-8).
//   max_raw: the raw-byte cap applied to the corrupt-record write.
calculate_corrupt_reserve :: proc(def: ^FieldDefinition, record_length: int, corrupt_field_idx: i32) -> (reserve: int, max_raw: int) {
    if corrupt_field_idx < 0 do return 0, 0
    if record_length > 0 {
        // Fixed-width: a record is exactly record_length bytes — exact, no truncation.
        max_raw = record_length
    } else {
        // Delimited: bound by the furthest field plus headroom for trailing content.
        max_raw = calculate_max_field_extent(def) + CORRUPT_HEADROOM
    }
    // Latin-1 -> UTF-8 can double the byte length (FIX-004), matching the per-field reserve.
    reserve = 2 * max_raw
    return reserve, max_raw
}

// FilterType enumerates the comparison operators for a pushed-down filter.
// The integer values are part of the FFI contract with the Scala filter compiler.
FilterType :: enum u8 {
    EqualTo = 0,
    LessThan = 1,
    LessThanOrEqual = 2,
    GreaterThan = 3,
    GreaterThanOrEqual = 4,
    // Gap #4 — extended pushdown ops. These reuse the existing 48-byte struct:
    //   IsNull/IsNotNull carry no operand.
    //   StringStartsWith carries the prefix bytes in val_str_ptr/val_str_len.
    //   In carries a value-set blob in val_str_ptr/val_str_len with the element
    //   count in val_int. For numeric columns (Int/Long/Short/Byte) the blob is a
    //   packed array of val_int little-endian i64 values; for String columns it is
    //   a sequence of (i32 little-endian length, bytes) entries.
    IsNull = 5,
    IsNotNull = 6,
    In = 7,
    StringStartsWith = 8,
    // V2 function-call leaves (Proposal 00). Pure byte ops on the raw fixed-width field — no
    // String materialization:
    //   CharLength:    length(col) <cmp> N. The trimmed field length is compared to val_int
    //                  using the comparison sub-op carried in `precision` (0=Eq..4=Ge).
    //   StringEndsWith: endswith(col, suffix). memcmp of the trailing bytes against val_str.
    //   SubstringEq:   substring(col, off, len) == literal (also year/month/day on a compact
    //                  fixed-width date, mapped Scala-side to a byte window). val_int = start
    //                  offset within the trimmed field; val_str = expected bytes.
    CharLength = 9,
    StringEndsWith = 10,
    SubstringEq = 11,
}

// FilterDefinition is the 48-byte FFI struct describing one pushed-down filter
// (built by the Scala FixateFilterCompiler). Its src_offset/src_length are resolved
// from the ORIGINAL schema so the filter still locates its bytes when the column is
// pruned from the output blueprint. The 48-byte size is asserted below and must match
// the Scala FilterDefinitionLayout.
//
// Fields:
//   field_idx: Column index in the pruned schema.
//   type_code: FieldType of the filtered column (String/Int/Long supported).
//   op: The comparison operator.
//   val_int: Comparison value for Int filters.
//   val_long: Comparison value for Long filters.
//   val_str_ptr/val_str_len: Comparison value for String filters.
//   src_offset/src_length: Byte window of the field within the raw record.
FilterDefinition :: struct {
    field_idx:      i32,
    type_code:      FieldType,
    op:             FilterType,
    // precision/scale are meaningful only for Decimal filters (fill what was padding at
    // offsets 6-7). For Float/Double filters the comparand is stored in val_long as the
    // f64 bit pattern; for Decimal the literal is carried as a string in val_str.
    precision:      u8,
    scale:          u8,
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

// FilterNodeKind tags a node in the pushed-down predicate TREE. The flat FilterDefinition[]
// array carries the leaf comparisons (unchanged); this parallel node program composes them
// with boolean AND/OR/NOT so the V2 Predicate API can push `(a < 5 OR b > 10) AND c IS NOT NULL`
// as one native pass. Integer values are part of the FFI contract with the Scala compiler.
FilterNodeKind :: enum u8 {
    Leaf = 0, // evaluate filters[child_a]
    And  = 1, // child_a AND child_b
    Or   = 2, // child_a OR  child_b
    Not  = 3, // NOT child_a
}

// FilterNode is one node of the predicate tree. Leaves reference the existing FilterDefinition
// array by index (child_a); And/Or reference two child NODES (child_a, child_b); Not references
// one child node (child_a). The tree is evaluated from the root (the LAST node, index
// node_count-1), so the Scala compiler must emit children before their parent (post-order).
// 12-byte fixed layout — must match the Scala FilterNodeLayout.
FilterNode :: struct {
    kind:    FilterNodeKind,
    _pad:    [3]u8,
    child_a: i32,
    child_b: i32,
}
#assert(size_of(FilterNode) == 12)
