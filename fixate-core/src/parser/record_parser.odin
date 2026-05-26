package parser

import "core:mem"
@(require) import "core:time"

import bp "../blueprint"
import "../engine"
import "../writer"
import ag "../aggregate"
import dt "../datetime"
import dec "../decimal"

// Compile-time gate for per-column parse-cycle profiling (rdtsc in the hot loop).
// Enable with `-define:FIXATE_PROFILE=true`. Off by default: the two rdtsc reads
// per field per row serialize the CPU pipeline and dominate full-schema throughput.
PROFILE_COLUMNS :: #config(FIXATE_PROFILE, false)

// RecordType classifies a raw record as a data, header, or trailer line, which selects the
// row-building path taken for it.
RecordType :: enum {
    Data,
    Header,
    Trailer,
}

// Classifies a record as Data, Header, or Trailer. When a record-type column is configured,
// it reads that column's leading byte and matches it against the header/trailer/data
// indicators; otherwise the first skip_header_lines records are treated as headers.
//
// Parameters:
//   engine: The active engine.
//   record: The raw record bytes.
//
// Returns:
//   The record's RecordType.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
determine_record_type :: proc(engine: ^engine.EngineInstance, record: []u8) -> RecordType {
    if engine.config.record_type_col_idx >= 0 {
        col_idx := int(engine.config.record_type_col_idx)
        child := &engine.blueprint.nested_fields[col_idx]
        start := int(child.offset)
        length := int(child.length)
        if start + length <= len(record) {
            field_val := record[start : start + length]
            trimmed := writer.trim_space_bytes(field_val)
            if len(trimmed) > 0 {
                char := trimmed[0]
                if char == engine.config.header_indicator do return .Header
                if char == engine.config.trailer_indicator do return .Trailer
                if char == engine.config.data_indicator do return .Data
            }
        }
    }
    if engine.lines_parsed < int(engine.config.skip_header_lines) {
        return .Header
    }
    return .Data
}

// Extracts and parses the next delimiter-terminated record from the decode buffer, using
// the SIMD char-search to find the delimiter and stripping a trailing CR. Advances the
// read cursor past the delimiter.
//
// Parameters:
//   engine: The active engine.
//
// Returns:
//   True if a complete record was found and parsed; false if no delimiter is buffered yet.
//
// Allocator behavior:
//   This procedure does not itself allocate; downstream row writes may grow the row buffer.
parse_next_record_delimited :: proc(engine: ^engine.EngineInstance) -> bool {
    delim_pos := -1
    bytes_to_scan := engine.local_write_offset - engine.local_read_offset
    if bytes_to_scan > 0 {
        slice_to_scan := engine.local_buf[engine.local_read_offset : engine.local_write_offset]
        idx := engine.dispatch.char_search(raw_data(slice_to_scan), engine.delimiter, len(slice_to_scan))
        if idx >= 0 {
            delim_pos = engine.local_read_offset + idx
        }
    }
    if delim_pos == -1 do return false
    
    record_slice := engine.local_buf[engine.local_read_offset : delim_pos]
    if len(record_slice) > 0 && record_slice[len(record_slice) - 1] == '\r' {
        record_slice = record_slice[:len(record_slice) - 1]
    }
    parse_single_record(engine, record_slice)
    engine.local_read_offset = delim_pos + 1
    return true
}

// Extracts and parses the next fixed-length record from the decode buffer when at least
// record_length bytes are buffered, advancing the read cursor by record_length.
//
// Parameters:
//   engine: The active engine.
//
// Returns:
//   True if a full record was available and parsed; false if not enough bytes are buffered.
//
// Allocator behavior:
//   This procedure does not itself allocate; downstream row writes may grow the row buffer.
parse_next_record_fixed :: proc(engine: ^engine.EngineInstance) -> bool {
    record_len := engine.config.record_length
    if engine.local_write_offset - engine.local_read_offset >= record_len {
        record_slice := engine.local_buf[engine.local_read_offset : engine.local_read_offset + record_len]
        parse_single_record(engine, record_slice)
        engine.local_read_offset += record_len
        return true
    }
    return false
}

// Parses the next record from the decode buffer, dispatching to the fixed-width path when
// record_length > 0 and the delimited path otherwise.
//
// Parameters:
//   engine: The active engine.
//
// Returns:
//   True if a record was parsed, false if no complete record is buffered yet.
//
// Allocator behavior:
//   This procedure does not itself allocate; downstream row writes may grow the row buffer.
parse_next_record :: proc(engine: ^engine.EngineInstance) -> bool {
    if engine.config.record_length == 0 {
        return parse_next_record_delimited(engine)
    }
    return parse_next_record_fixed(engine)
}

// Checks that a record is well-formed enough to parse: in fixed-width mode the length must
// equal record_length (and when fixed_bounds_safe the per-field loop is skipped), and every
// scalar field's offset+length must fit within the record (skipping the special
// corrupt/header/trailer columns).
//
// Parameters:
//   engine: The active engine.
//   record: The raw record bytes.
//
// Returns:
//   ok: True if the record passes bounds validation.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
validate_record_bounds :: proc(engine: ^engine.EngineInstance, record: []u8) -> (ok: bool) {
    if engine.config.record_length > 0 {
        if len(record) != engine.config.record_length do return false
        // All field offsets pre-validated against record_length at init; the
        // per-field loop below would be redundant.
        if engine.fixed_bounds_safe do return true
    } else {
        // Delimited mode: a single compare against the hoisted max scalar requirement
        // proves every scalar top-level field is in-bounds, replacing the full per-field
        // walk over the (colder) FieldDefinition array for the common full-length record.
        // Only when the record is short do we fall through to the exact per-field loop,
        // so malformed-routing semantics are byte-identical.
        if len(record) >= engine.max_required_len do return true
    }

    // Hoist the special-column indices so the inner loop keeps them in registers instead of
    // re-loading them from the EngineInstance on every iteration.
    corrupt_idx := engine.config.corrupt_field_idx
    header_idx  := engine.config.header_field_idx
    trailer_idx := engine.config.trailer_field_idx
    for i in 0..<engine.blueprint.field_count {
        if i32(i) == corrupt_idx || i32(i) == header_idx || i32(i) == trailer_idx {
            continue
        }
        child := &engine.blueprint.nested_fields[i]
        if child.type_code != .Struct && child.type_code != .Array {
            start := int(child.offset)
            length := int(child.length)
            if start + length > len(record) do return false
        }
    }
    return true
}

// Evaluates a String pushed-down filter by lexicographically comparing the trimmed field
// bytes against the filter's comparison string per the filter's operator.
//
// Parameters:
//   trimmed: The trimmed field bytes.
//   filter: The filter definition.
//
// Returns:
//   True if the field satisfies the filter (the record is kept).
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
check_string_filter :: proc(trimmed: []u8, filter: ^bp.FilterDefinition) -> bool {
    filter_str_slice := filter.val_str_ptr[:filter.val_str_len]
    cmp := mem.compare(trimmed, filter_str_slice)
    #partial switch filter.op {
    case .EqualTo:
        return cmp == 0
    case .LessThan:
        return cmp < 0
    case .LessThanOrEqual:
        return cmp <= 0
    case .GreaterThan:
        return cmp > 0
    case .GreaterThanOrEqual:
        return cmp >= 0
    }
    return true
}

// check_starts_with_filter evaluates a StringStartsWith pushed-down filter: the field is kept
// when its trimmed bytes begin with the filter's prefix (carried in val_str_ptr/val_str_len).
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
// sample_hash is splitmix64 — a fast, well-distributed integer finalizer. Mixing
// (seed + per-row ordinal) gives a deterministic, seed-respecting pseudo-random value per row
// for the Bernoulli TABLESAMPLE decision (kept when the value < sample_threshold). No allocation.
sample_hash :: proc(x: u64) -> u64 {
    z := x + 0x9E3779B97F4A7C15
    z = (z ~ (z >> 30)) * 0xBF58476D1CE4E5B9
    z = (z ~ (z >> 27)) * 0x94D049BB133111EB
    return z ~ (z >> 31)
}

// sample_skip returns true when the current data row should be DROPPED by the pushed Bernoulli
// TABLESAMPLE (so the caller skips it before any field parse / aggregate fold). No-op when
// sampling is inactive. Applied uniformly on the row path and the aggregate path so that, e.g.,
// df.sample(f).count() counts only the sampled rows.
sample_skip :: #force_inline proc(engine: ^engine.EngineInstance) -> bool {
    if !engine.sample_active do return false
    engine.sample_ordinal += 1
    return sample_hash(engine.sample_seed + engine.sample_ordinal) >= engine.sample_threshold
}

check_starts_with_filter :: proc(trimmed: []u8, filter: ^bp.FilterDefinition) -> bool {
    prefix_len := int(filter.val_str_len)
    if prefix_len <= 0 do return true
    if len(trimmed) < prefix_len do return false
    prefix := filter.val_str_ptr[:prefix_len]
    return mem.compare(trimmed[:prefix_len], prefix) == 0
}

// check_ends_with_filter: endswith(col, suffix) — memcmp the trailing bytes of the trimmed
// field against the suffix in val_str. No String allocation.
check_ends_with_filter :: proc(trimmed: []u8, filter: ^bp.FilterDefinition) -> bool {
    suffix_len := int(filter.val_str_len)
    if suffix_len <= 0 do return true
    if len(trimmed) < suffix_len do return false
    suffix := filter.val_str_ptr[:suffix_len]
    return mem.compare(trimmed[len(trimmed) - suffix_len:], suffix) == 0
}

// check_char_length_filter: length(col) <cmp> N. The trimmed field length (a memrchr for the
// pad byte, already done by trim_space_bytes — no String, no codepoint count) is compared to
// val_int using the comparison sub-op stored in `precision` (0=Eq,1=Lt,2=Le,3=Gt,4=Ge).
check_char_length_filter :: proc(trimmed: []u8, filter: ^bp.FilterDefinition) -> bool {
    n := i32(len(trimmed))
    target := filter.val_int
    switch filter.precision {
    case 0: return n == target
    case 1: return n <  target
    case 2: return n <= target
    case 3: return n >  target
    case 4: return n >= target
    }
    return false
}

// check_substring_eq_filter: substring(col, off, len) == literal (and year/month/day on a
// compact fixed-width date, which the Scala compiler lowers to a byte window). Compares the
// trimmed field's [val_int : val_int+val_str_len] window to val_str via memcmp. No allocation.
check_substring_eq_filter :: proc(trimmed: []u8, filter: ^bp.FilterDefinition) -> bool {
    sub_off := int(filter.val_int)
    sub_len := int(filter.val_str_len)
    if sub_off < 0 || sub_len <= 0 do return false
    if sub_off + sub_len > len(trimmed) do return false
    expected := filter.val_str_ptr[:sub_len]
    return mem.compare(trimmed[sub_off : sub_off + sub_len], expected) == 0
}

// check_in_filter evaluates an In (membership) pushed-down filter. The value-set blob is
// carried in val_str_ptr/val_str_len with the element count in val_int. For numeric columns
// (Int/Long/Short/Byte) the blob is a packed array of val_int little-endian i64 values and
// the field is parsed to an integer (range-checked for Byte/Short/Int) before membership
// testing. For String columns the blob is a sequence of (i32 little-endian length, bytes)
// entries compared against the trimmed field bytes.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
check_in_filter :: proc(eng: ^engine.EngineInstance, trimmed: []u8, filter: ^bp.FilterDefinition) -> bool {
    count := int(filter.val_int)
    if count <= 0 do return false
    blob_len := int(filter.val_str_len)
    if blob_len <= 0 do return false
    blob := filter.val_str_ptr[:blob_len]

    #partial switch filter.type_code {
    case .Int, .Long, .Short, .Byte:
        val, parse_ok := writer.parse_long_inline(eng, trimmed)
        if !parse_ok do return false
        if val == 0 && eng.config.zero_numerics_as_null do return false
        if !writer.check_numeric_bounds(val, filter.type_code) do return false
        // Packed i64 little-endian values.
        if blob_len < count * 8 do return false
        for i in 0..<count {
            cand := (transmute(^i64)&blob[i * 8])^
            if cand == val do return true
        }
        return false
    case .String:
        // Sequence of (i32 little-endian length, bytes) entries.
        pos := 0
        for _ in 0..<count {
            if pos + 4 > blob_len do return false
            elem_len := int((transmute(^i32)&blob[pos])^)
            pos += 4
            if elem_len < 0 || pos + elem_len > blob_len do return false
            if mem.compare(trimmed, blob[pos : pos + elem_len]) == 0 do return true
            pos += elem_len
        }
        return false
    }
    return false
}

// Evaluates an Int pushed-down filter: parses the field as an integer and compares against
// the filter's int value per its operator. A parse failure, or a zero treated as null,
// excludes the record.
//
// Parameters:
//   trimmed: The trimmed field bytes.
//   filter: The filter definition.
//   zero_as_null: When true, a parsed 0 is treated as null and fails the filter.
//
// Returns:
//   True if the field satisfies the filter (the record is kept).
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
check_int_filter :: proc(eng: ^engine.EngineInstance, trimmed: []u8, filter: ^bp.FilterDefinition) -> bool {
    val, parse_ok := writer.parse_long_inline(eng, trimmed)
    if !parse_ok do return false
    if val == 0 && eng.config.zero_numerics_as_null do return false
    // C1: the field value must fit in the column's declared integer range
    // (Byte −128..127, Short −32768..32767, Int −2^31..2^31−1). Without this a
    // value beyond i32 range (e.g. 2^32) would silently truncate via i32(val) and
    // could falsely match a threshold (e.g. EqualTo 0). The full-parse path rejects
    // such fields as corrupt; the pushed-filter path must likewise exclude them.
    if !writer.check_numeric_bounds(val, filter.type_code) do return false

    #partial switch filter.op {
    case .EqualTo:
        return i32(val) == filter.val_int
    case .LessThan:
        return i32(val) < filter.val_int
    case .LessThanOrEqual:
        return i32(val) <= filter.val_int
    case .GreaterThan:
        return i32(val) > filter.val_int
    case .GreaterThanOrEqual:
        return i32(val) >= filter.val_int
    }
    return true
}

// Evaluates a Long pushed-down filter: parses the field as a 64-bit integer and compares
// against the filter's long value per its operator. A parse failure, or a zero treated as
// null, excludes the record.
//
// Parameters:
//   trimmed: The trimmed field bytes.
//   filter: The filter definition.
//   zero_as_null: When true, a parsed 0 is treated as null and fails the filter.
//
// Returns:
//   True if the field satisfies the filter (the record is kept).
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
check_long_filter :: proc(eng: ^engine.EngineInstance, trimmed: []u8, filter: ^bp.FilterDefinition) -> bool {
    val, parse_ok := writer.parse_long_inline(eng, trimmed)
    if !parse_ok do return false
    if val == 0 && eng.config.zero_numerics_as_null do return false
    
    #partial switch filter.op {
    case .EqualTo:
        return val == filter.val_long
    case .LessThan:
        return val < filter.val_long
    case .LessThanOrEqual:
        return val <= filter.val_long
    case .GreaterThan:
        return val > filter.val_long
    case .GreaterThanOrEqual:
        return val >= filter.val_long
    }
    return true
}

// Evaluates one pushed-down filter against a record. Reads the field from the filter's
// self-described src_offset/src_length, treats a null/out-of-bounds field as failing, then
// dispatches to the type-specific comparison. Unsupported filter types pass through (kept).
//
// Parameters:
//   engine: The active engine.
//   record: The raw record bytes.
//   filter: The filter definition.
//
// Returns:
//   True if the record satisfies the filter (kept), false to exclude it.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
check_single_filter :: proc(engine: ^engine.EngineInstance, record: []u8, filter: ^bp.FilterDefinition) -> bool {
    // Read the field by its self-described source location (resolved from the original
    // schema), NOT via the blueprint — the filter column may be pruned from the output.
    start := int(filter.src_offset)
    length := int(filter.src_length)
    if start + length > len(record) do return false

    trimmed := writer.trim_space_bytes(record[start : start + length])

    // Gap #4: IsNull / IsNotNull are evaluated on the field's null status and must be
    // handled BEFORE the generic null short-circuit below (which excludes null fields).
    field_null := writer.is_field_null(engine, trimmed)
    #partial switch filter.op {
    case .IsNull:
        return field_null
    case .IsNotNull:
        return !field_null
    }

    if field_null do return false

    // Gap #4: StringStartsWith and In dispatch on the operator (independent of the
    // five comparison ops handled by the per-type comparators below).
    #partial switch filter.op {
    case .StringStartsWith:
        return check_starts_with_filter(trimmed, filter)
    case .StringEndsWith:
        return check_ends_with_filter(trimmed, filter)
    case .CharLength:
        return check_char_length_filter(trimmed, filter)
    case .SubstringEq:
        return check_substring_eq_filter(trimmed, filter)
    case .In:
        return check_in_filter(engine, trimmed, filter)
    }

    #partial switch filter.type_code {
    case .String:
        return check_string_filter(trimmed, filter)
    case .Int, .Byte, .Short:
        // Byte/Short share the i32 comparison path (their values fit in i32).
        return check_int_filter(engine, trimmed, filter)
    case .Long:
        return check_long_filter(engine, trimmed, filter)
    case .Double, .Float:
        return check_double_filter(engine, trimmed, filter)
    case .Decimal:
        return check_decimal_filter(engine, trimmed, filter)
    case .Boolean:
        return check_bool_filter(trimmed, filter)
    case .Date:
        return check_date_filter(engine, trimmed, filter)
    }
    return true
}

// check_double_filter evaluates a comparison predicate on a Float/Double column. The field
// is parsed with the fast-float kernel; the comparand is carried as the f64 bit pattern in
// val_long (the Scala side rounds it to f32 for Float columns, and a Float field is likewise
// narrowed to f32 before comparing so both sides share f32 precision).
check_double_filter :: proc(eng: ^engine.EngineInstance, trimmed: []u8, filter: ^bp.FilterDefinition) -> bool {
    val, parse_ok := writer.parse_f64_inline(eng, trimmed)
    if !parse_ok do return false
    if val == 0 && eng.config.zero_numerics_as_null do return false
    if filter.type_code == .Float do val = f64(f32(val))
    target := transmute(f64)filter.val_long

    #partial switch filter.op {
    case .EqualTo:
        return val == target
    case .LessThan:
        return val < target
    case .LessThanOrEqual:
        return val <= target
    case .GreaterThan:
        return val > target
    case .GreaterThanOrEqual:
        return val >= target
    }
    return true
}

// check_decimal_filter evaluates a comparison predicate on a Decimal column. Both the field
// and the literal (carried as a string in val_str) are parsed to unscaled integers at the
// column's precision/scale (and the engine's rounding mode), so comparing the unscaled values
// is exact and matches the full-parse representation.
check_decimal_filter :: proc(eng: ^engine.EngineInstance, trimmed: []u8, filter: ^bp.FilterDefinition) -> bool {
    prec := int(filter.precision)
    scale := int(filter.scale)
    rmode := int(eng.config.decimal_rounding_mode)

    field_val, ok1 := dec.parse_decimal_fast(trimmed, prec, scale, rmode)
    if !ok1 do return false
    if field_val == 0 && eng.config.zero_numerics_as_null do return false

    if filter.val_str_len <= 0 do return true
    lit := filter.val_str_ptr[:int(filter.val_str_len)]
    lit_val, ok2 := dec.parse_decimal_fast(lit, prec, scale, rmode)
    if !ok2 do return true   // unparseable literal: do not exclude (defensive; should not happen)

    #partial switch filter.op {
    case .EqualTo:
        return field_val == lit_val
    case .LessThan:
        return field_val < lit_val
    case .LessThanOrEqual:
        return field_val <= lit_val
    case .GreaterThan:
        return field_val > lit_val
    case .GreaterThanOrEqual:
        return field_val >= lit_val
    }
    return true
}

// parse_bool_default interprets a trimmed field as a boolean using the default rules
// (no per-column true-value): "true" (case-insensitive) or a single T/t/Y/y/1 -> true.
parse_bool_default :: proc(trimmed: []u8) -> bool {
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

// check_bool_filter evaluates an equality predicate on a Boolean column. Only EqualTo is
// pushed for booleans (ordering predicates are not), so other ops pass through.
check_bool_filter :: proc(trimmed: []u8, filter: ^bp.FilterDefinition) -> bool {
    is_true := parse_bool_default(trimmed)
    target := filter.val_int != 0
    #partial switch filter.op {
    case .EqualTo:
        return is_true == target
    }
    return true
}

// check_date_filter evaluates a comparison predicate on a Date column. The column's parse
// format is carried in val_str (overloaded for date filters; empty => integer epoch-day
// field), and the threshold is epoch days in val_int.
check_date_filter :: proc(eng: ^engine.EngineInstance, trimmed: []u8, filter: ^bp.FilterDefinition) -> bool {
    days: i32
    ok: bool
    if filter.val_str_len > 0 {
        days, ok = dt.parse_date(trimmed, filter.val_str_ptr[:filter.val_str_len])
    } else {
        v, pok := writer.parse_long_inline(eng, trimmed)
        days, ok = i32(v), pok
    }
    if !ok do return false
    // FIX-011: match the full-parse null rule (field_parsers_flat.odin) — when
    // zero_numerics_as_null is set, an epoch-day-0 Date is null, and a null field
    // fails the filter (parity with the is_field_null path in check_single_filter).
    if days == 0 && eng.config.zero_numerics_as_null do return false

    #partial switch filter.op {
    case .EqualTo:
        return days == filter.val_int
    case .LessThan:
        return days < filter.val_int
    case .LessThanOrEqual:
        return days <= filter.val_int
    case .GreaterThan:
        return days > filter.val_int
    case .GreaterThanOrEqual:
        return days >= filter.val_int
    }
    return true
}

// Evaluates all pushed-down filters against a record with AND semantics, short-circuiting
// on the first failure.
//
// Parameters:
//   engine: The active engine.
//   record: The raw record bytes.
//
// Returns:
//   True if the record passes every filter, false if any filter excludes it.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
evaluate_early_filters :: proc(engine: ^engine.EngineInstance, record: []u8) -> bool {
    // V2 Predicate pushdown: when a node tree is present, evaluate the boolean expression from
    // its root (the last node). Recursion depth is the (small, init-bounded) tree depth and uses
    // the C stack, not the allocator, so the panic-allocator/no-hot-path-alloc invariant holds.
    if engine.node_count > 0 {
        return eval_predicate_node(engine, record, int(engine.node_count) - 1)
    }
    // Legacy / pure-conjunction parity: AND all leaf filters, short-circuiting on first failure.
    for i in 0..<engine.filter_count {
        if !check_single_filter(engine, record, &engine.filters[i]) do return false
    }
    return true
}

// eval_predicate_node evaluates the predicate tree node at `idx`. Leaves dispatch to
// check_single_filter on filters[child_a]; And/Or short-circuit over their two child nodes; Not
// negates its single child. No dynamic allocation.
eval_predicate_node :: proc(engine: ^engine.EngineInstance, record: []u8, idx: int) -> bool {
    n := &engine.nodes[idx]
    switch n.kind {
    case .Leaf:
        return check_single_filter(engine, record, &engine.filters[n.child_a])
    case .Not:
        return !eval_predicate_node(engine, record, int(n.child_a))
    case .And:
        return eval_predicate_node(engine, record, int(n.child_a)) &&
               eval_predicate_node(engine, record, int(n.child_b))
    case .Or:
        return eval_predicate_node(engine, record, int(n.child_a)) ||
               eval_predicate_node(engine, record, int(n.child_b))
    }
    return true
}

// Parses every top-level field of a data record into the row writer via the flat schedule.
// The corrupt/header/trailer columns (when configured) are skipped or nulled. A field that
// fails to parse marks the record corrupt and, in FailFast mode, flags an engine error and
// returns immediately; otherwise the field is written null and parsing continues.
//
// Parameters:
//   engine: The active engine.
//   record: The raw record bytes.
//   wr: The row writer for the output row.
//
// Returns:
//   corrupt: True if any field failed to parse.
//
// Allocator behavior:
//   This procedure does not itself allocate; variable-width writes may grow the row buffer.
parse_normal_fields :: proc(engine: ^engine.EngineInstance, record: []u8, wr: ^writer.UnsafeRowWriter) -> (corrupt: bool) {
    // The corrupt/header/trailer columns are special-cased only when configured.
    // In the common case all three indices are -1, so a single hoisted branch lets
    // the loop skip three per-field comparisons. has_special_cols is resolved once at
    // init (engine.EngineInstance) rather than re-derived on every record.
    has_special := engine.has_special_cols

    // Publish the record once so the per-field parser reads it via eng instead of taking a
    // by-value slice argument on every field call.
    engine.cur_record = record

    for i in 0..<engine.schedule.top_level_count {
        if has_special {
            if i32(i) == engine.config.corrupt_field_idx do continue
            if i32(i) == engine.config.header_field_idx || i32(i) == engine.config.trailer_field_idx {
                writer.row_writer_write_null(wr, u32(i))
                continue
            }
        }

        inst := &engine.schedule.instructions[i]
        success: bool
        when PROFILE_COLUMNS {
            start_cycles := time.read_cycle_counter()
            success = writer.parse_field_flat(engine, inst, wr)
            end_cycles := time.read_cycle_counter()
            engine.col_parse_cycles[i] += end_cycles - start_cycles
        } else {
            success = writer.parse_field_flat(engine, inst, wr)
        }

        if !success {
            corrupt = true
            if engine.config.mode == .FailFast {
                engine.error_flagged = true
                return true
            }
            writer.row_writer_write_null(wr, u32(i))
        }
    }
    return corrupt
}

// Processes one DATA record. In aggregate mode it applies pushed filters then folds the
// record into the aggregate accumulators (no output row). Otherwise it enforces the row
// limit, validates bounds (routing malformed records per parse mode), applies filters,
// builds the output UnsafeRow, handles the corrupt-record column, and commits the row.
//
// Parameters:
//   engine: The active engine.
//   record: The raw data record bytes.
//
// Allocator behavior:
//   This procedure does not itself allocate; variable-width writes may grow the row buffer.
parse_normal_record :: proc(engine: ^engine.EngineInstance, record: []u8) {
    // Partition short-circuit (Proposal 04): the pushed predicates are all on columns the user
    // declared constant per file, so the FIRST data record's partition value decides the whole
    // file. If it fails the filters, abort the file (skip parsing every remaining record) rather
    // than evaluating each row. Per-row filtering below remains the correctness backstop for a
    // file that passes. Bounds must be valid to read the partition columns.
    if engine.partition_short_circuit && !engine.partition_checked {
        engine.partition_checked = true
        if validate_record_bounds(engine, record) && !evaluate_early_filters(engine, record) {
            engine.destroy_requested = true
            return
        }
    }

    // In aggregate mode, accumulate into the agg accumulators instead of building an
    // output row. Pushed filters are applied first (filters are self-describing via
    // src_offset/len, so they work without the column being in the output blueprint),
    // then the surviving record is folded into the aggregates.
    if engine.agg_mode {
        if engine.filter_count > 0 && !evaluate_early_filters(engine, record) do return
        // Sample BEFORE folding so a pushed sample composes with a pushed aggregate
        // (e.g. df.sample(f).count() aggregates only the sampled rows).
        if sample_skip(engine) do return
        ag.agg_update_record(engine, record)
        return
    }

    if engine.limit > 0 && engine.emitted_count >= engine.limit {
        engine.destroy_requested = true
        return
    }
    if !validate_record_bounds(engine, record) {
        handle_malformed_record(engine, record)
        return
    }
    if !evaluate_early_filters(engine, record) do return

    // Pushed TABLESAMPLE: a non-selected surviving row is dropped BEFORE the field parse, so the
    // ~(1-fraction) of rows we discard never pay the parse cost (the whole point — parse is ~44%
    // of the work, decompression ~0.6%, so this captures nearly all of df.sample()'s win).
    if sample_skip(engine) do return

    row_buf := writer.get_row_buffer(engine)
    wr: writer.UnsafeRowWriter
    writer.row_writer_init(&wr, row_buf, engine.blueprint.field_count, engine)

    record_corrupt := parse_normal_fields(engine, record, &wr)
    if engine.error_flagged do return

    if !writer.handle_corrupt_record_fields(engine, record, record_corrupt, &wr) do return

    writer.commit_output_slot(engine, row_buf, &wr)
    engine.emitted_count += 1
    if engine.limit > 0 && engine.emitted_count >= engine.limit {
        engine.destroy_requested = true
    }
}

// Maintains a sliding window of the last T data records so the final T records can be
// emitted as trailer rows at EOF. While the pool has room the record is copied in; once
// full, the oldest buffered record is parsed as a normal data record and the window slides
// to make room for the new one.
//
// Parameters:
//   engine: The active engine.
//   record: The raw data record bytes.
//   T: The trailer window size (skip_trailer_lines).
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory; it copies into the preallocated pool.
buffer_pending_record :: proc(engine: ^engine.EngineInstance, record: []u8, T: int) {
    // FIX-005: a record longer than the fixed pool slot cannot be buffered without
    // truncation (which would later be parsed as if complete). Route it to the
    // malformed path instead of silently copying min(len, slot_cap) bytes.
    if engine.pending_count < T {
        idx := engine.pending_count
        if len(record) > len(engine.pending_raw_pool[idx]) {
            handle_malformed_record(engine, record)
            return
        }
        mem.copy(raw_data(engine.pending_raw_pool[idx]), raw_data(record), len(record))
        engine.pending_raw_lens[idx] = len(record)
        engine.pending_count += 1
    } else {
        idx := T - 1
        if len(record) > len(engine.pending_raw_pool[idx]) {
            handle_malformed_record(engine, record)
            return
        }

        oldest := engine.pending_raw_pool[0][:engine.pending_raw_lens[0]]
        parse_normal_record(engine, oldest)

        for i in 0..<T - 1 {
            mem.copy(raw_data(engine.pending_raw_pool[i]), raw_data(engine.pending_raw_pool[i + 1]), engine.pending_raw_lens[i + 1])
            engine.pending_raw_lens[i] = engine.pending_raw_lens[i + 1]
        }

        mem.copy(raw_data(engine.pending_raw_pool[idx]), raw_data(record), len(record))
        engine.pending_raw_lens[idx] = len(record)
    }
}

// Routes one raw record by its determined type: header records to write_header_row,
// trailer records to write_trailer_row, and data records either straight to
// parse_normal_record or into the trailer sliding window when skip_trailer_lines > 0.
// Increments the parsed-line counter.
//
// Parameters:
//   engine: The active engine.
//   record: The raw record bytes.
//
// Allocator behavior:
//   This procedure does not itself allocate; variable-width writes may grow the row buffer.
parse_single_record :: proc(engine: ^engine.EngineInstance, record: []u8) {
    // Fast route: with no record-type discriminator column and no header skipping, every
    // record is Data — skip determine_record_type and its per-record field re-derivation.
    if engine.is_plain_data_stream {
        engine.lines_parsed += 1
        T := int(engine.config.skip_trailer_lines)
        if T == 0 {
            parse_normal_record(engine, record)
        } else {
            buffer_pending_record(engine, record, T)
        }
        return
    }

    rec_type := determine_record_type(engine, record)
    engine.lines_parsed += 1

    if rec_type == .Header {
        if engine.config.header_field_idx >= 0 {
            writer.write_header_row(engine, record)
        }
        return
    }
    if rec_type == .Trailer {
        if engine.config.trailer_field_idx >= 0 {
            writer.write_trailer_row(engine, record)
        }
        return
    }
    
    T := int(engine.config.skip_trailer_lines)
    if T == 0 {
        parse_normal_record(engine, record)
    } else {
        buffer_pending_record(engine, record, T)
    }
}

// Parses a final unterminated buffer tail (delimited mode at EOF) as one record, if any
// bytes remain.
//
// Parameters:
//   engine: The active engine.
//   record: The remaining tail bytes.
//
// Allocator behavior:
//   This procedure does not itself allocate; variable-width writes may grow the row buffer.
parse_remaining_as_record :: proc(engine: ^engine.EngineInstance, record: []u8) {
    if len(record) > 0 {
        parse_single_record(engine, record)
    }
}

// Handles a record that failed bounds validation according to the parse mode: FailFast
// flags an engine error, Permissive emits a corrupt row, and DropMalformed silently drops it.
//
// Parameters:
//   engine: The active engine.
//   record: The raw malformed record bytes.
//
// Allocator behavior:
//   This procedure does not itself allocate; the Permissive path's row write may grow the
//   row buffer.
handle_malformed_record :: proc(engine: ^engine.EngineInstance, record: []u8) {
    if engine.config.mode == .FailFast {
        engine.error_flagged = true
    } else if engine.config.mode == .Permissive {
        writer.write_corrupt_row(engine, record)
    }
}
