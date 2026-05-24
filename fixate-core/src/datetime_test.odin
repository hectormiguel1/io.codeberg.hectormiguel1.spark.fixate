package fixate

import "core:testing"
import "core:fmt"
import "core:mem"

import bp "./blueprint"
import eng "./engine"
import wr "./writer"
import dt "./datetime"
import sh "./search"
import dec "./decimal"

// ---------------------------------------------------------------------------
// Layout assertions for FieldDefinition (FFI contract with Scala).
// ---------------------------------------------------------------------------
@test
test_field_definition_layout :: proc(t: ^testing.T) {
    testing.expect(t, size_of(bp.FieldDefinition) == 96,
        fmt.tprintf("Expected FieldDefinition size 96, got %d", size_of(bp.FieldDefinition)))
    testing.expect(t, offset_of(bp.FieldDefinition, type_code)      ==  0, "type_code offset")
    testing.expect(t, offset_of(bp.FieldDefinition, precision)       ==  1, "precision offset")
    testing.expect(t, offset_of(bp.FieldDefinition, scale)           ==  2, "scale offset")
    testing.expect(t, offset_of(bp.FieldDefinition, offset)          ==  4, "offset field offset")
    testing.expect(t, offset_of(bp.FieldDefinition, length)          ==  8, "length offset")
    testing.expect(t, offset_of(bp.FieldDefinition, nested_fields)   == 16, "nested_fields offset")
    testing.expect(t, offset_of(bp.FieldDefinition, field_count)     == 24, "field_count offset")
    testing.expect(t, offset_of(bp.FieldDefinition, array_element)   == 32, "array_element offset")
    testing.expect(t, offset_of(bp.FieldDefinition, array_count)     == 40, "array_count offset")
    testing.expect(t, offset_of(bp.FieldDefinition, true_value_ptr)  == 48, "true_value_ptr offset")
    testing.expect(t, offset_of(bp.FieldDefinition, true_value_len)  == 56, "true_value_len offset")
    testing.expect(t, offset_of(bp.FieldDefinition, null_value_ptr)  == 64, "null_value_ptr offset")
    testing.expect(t, offset_of(bp.FieldDefinition, null_value_len)  == 72, "null_value_len offset")
    testing.expect(t, offset_of(bp.FieldDefinition, format_ptr)      == 80, "format_ptr offset")
    testing.expect(t, offset_of(bp.FieldDefinition, format_len)      == 88, "format_len offset")
}

// ---------------------------------------------------------------------------
// parse_date tests
// ---------------------------------------------------------------------------
@test
test_parse_date_iso :: proc(t: ^testing.T) {
    // 1970-01-01 → epoch day 0
    days, ok := dt.parse_date(transmute([]u8)string("1970-01-01"), transmute([]u8)string("yyyy-MM-dd"))
    testing.expect(t, ok, "parse_date 1970-01-01 should succeed")
    testing.expect(t, days == 0, fmt.tprintf("1970-01-01 → expected 0, got %d", days))

    // 1970-01-02 → epoch day 1
    days, ok = dt.parse_date(transmute([]u8)string("1970-01-02"), transmute([]u8)string("yyyy-MM-dd"))
    testing.expect(t, ok, "parse_date 1970-01-02 should succeed")
    testing.expect(t, days == 1, fmt.tprintf("1970-01-02 → expected 1, got %d", days))

    // 2026-05-23:
    // From epoch: 56 years + leap days. Computed: 20597 days.
    // Verify: 2024 is leap, 2000 is leap.
    // y=2026, m=5, d=23:
    //   yy = 2026-1 = 2025 (m<=2 is false, so yy=2026)
    //   era = 2026/400 = 5; yoe = 2026 - 5*400 = 26
    //   doy = (153*(5-3)+2)/5 + 23 - 1 = (153*2+2)/5 + 22 = 308/5 + 22 = 61 + 22 = 83 (0-indexed)
    //   doe = 26*365 + 26/4 - 26/100 + 83 = 9490 + 6 - 0 + 83 = 9579
    //   result = 5*146097 + 9579 - 719468 = 730485 + 9579 - 719468 = 20596
    // Let's trust the algorithm; just check a known reference.
    days, ok = dt.parse_date(transmute([]u8)string("2026-05-23"), transmute([]u8)string("yyyy-MM-dd"))
    testing.expect(t, ok, "parse_date 2026-05-23 should succeed")
    // 2026-05-23: days since epoch. Calculate:
    // From Python: datetime.date(2026,5,23).toordinal() - datetime.date(1970,1,1).toordinal() = 20596
    testing.expect(t, days == 20596, fmt.tprintf("2026-05-23 → expected 20596, got %d", days))

    // 2000-01-01 → known value: 10957 days since epoch
    days, ok = dt.parse_date(transmute([]u8)string("2000-01-01"), transmute([]u8)string("yyyy-MM-dd"))
    testing.expect(t, ok, "parse_date 2000-01-01 should succeed")
    testing.expect(t, days == 10957, fmt.tprintf("2000-01-01 → expected 10957, got %d", days))
}

@test
test_parse_date_compact :: proc(t: ^testing.T) {
    days, ok := dt.parse_date(transmute([]u8)string("19700101"), transmute([]u8)string("yyyyMMdd"))
    testing.expect(t, ok, "parse_date yyyyMMdd 1970-01-01 should succeed")
    testing.expect(t, days == 0, fmt.tprintf("19700101 → expected 0, got %d", days))

    days, ok = dt.parse_date(transmute([]u8)string("20260523"), transmute([]u8)string("yyyyMMdd"))
    testing.expect(t, ok, "parse_date yyyyMMdd 2026-05-23 should succeed")
    testing.expect(t, days == 20596, fmt.tprintf("20260523 → expected 20596, got %d", days))
}

@test
test_parse_date_us_slash :: proc(t: ^testing.T) {
    days, ok := dt.parse_date(transmute([]u8)string("01/01/1970"), transmute([]u8)string("MM/dd/yyyy"))
    testing.expect(t, ok, "parse_date MM/dd/yyyy 1970-01-01 should succeed")
    testing.expect(t, days == 0, fmt.tprintf("01/01/1970 → expected 0, got %d", days))

    days, ok = dt.parse_date(transmute([]u8)string("05/23/2026"), transmute([]u8)string("MM/dd/yyyy"))
    testing.expect(t, ok, "parse_date MM/dd/yyyy 2026-05-23 should succeed")
    testing.expect(t, days == 20596, fmt.tprintf("05/23/2026 → expected 20596, got %d", days))
}

@test
test_parse_date_malformed :: proc(t: ^testing.T) {
    // Wrong separator
    _, ok := dt.parse_date(transmute([]u8)string("2026/05/23"), transmute([]u8)string("yyyy-MM-dd"))
    testing.expect(t, !ok, "parse_date with wrong separator should fail")

    // Too short
    _, ok = dt.parse_date(transmute([]u8)string("2026-05"), transmute([]u8)string("yyyy-MM-dd"))
    testing.expect(t, !ok, "parse_date too short should fail")

    // Letters in numeric fields
    _, ok = dt.parse_date(transmute([]u8)string("20ab-05-23"), transmute([]u8)string("yyyy-MM-dd"))
    testing.expect(t, !ok, "parse_date with letters should fail")

    // Unsupported format
    _, ok = dt.parse_date(transmute([]u8)string("2026-05-23"), transmute([]u8)string("dd-MM-yyyy"))
    testing.expect(t, !ok, "parse_date unsupported format should fail")
}

// ---------------------------------------------------------------------------
// parse_timestamp tests
// ---------------------------------------------------------------------------
@test
test_parse_timestamp_space :: proc(t: ^testing.T) {
    // 1970-01-01 00:00:00 → 0 micros
    micros, ok := dt.parse_timestamp(
        transmute([]u8)string("1970-01-01 00:00:00"),
        transmute([]u8)string("yyyy-MM-dd HH:mm:ss"),
    )
    testing.expect(t, ok, "parse_timestamp 1970-01-01 00:00:00 should succeed")
    testing.expect(t, micros == 0, fmt.tprintf("epoch → expected 0, got %d", micros))

    // 1970-01-01 00:00:01 → 1_000_000 micros
    micros, ok = dt.parse_timestamp(
        transmute([]u8)string("1970-01-01 00:00:01"),
        transmute([]u8)string("yyyy-MM-dd HH:mm:ss"),
    )
    testing.expect(t, ok, "parse_timestamp +1s should succeed")
    testing.expect(t, micros == 1_000_000, fmt.tprintf("+1s → expected 1000000, got %d", micros))

    // 2026-05-23 14:30:00 → days_micros + time_micros
    // days=20596, offset=20596*86400*1e6 + 14*3600*1e6 + 30*60*1e6
    //           = 1779494400000000 + 50400000000 + 1800000000
    //           = 1779546600000000
    micros, ok = dt.parse_timestamp(
        transmute([]u8)string("2026-05-23 14:30:00"),
        transmute([]u8)string("yyyy-MM-dd HH:mm:ss"),
    )
    testing.expect(t, ok, "parse_timestamp 2026-05-23 14:30:00 should succeed")
    testing.expect(t, micros == 1779546600000000,
        fmt.tprintf("2026-05-23 14:30:00 → expected 1779546600000000, got %d", micros))
}

@test
test_parse_timestamp_millis :: proc(t: ^testing.T) {
    // 1970-01-01 00:00:00.123 → 123_000 micros
    micros, ok := dt.parse_timestamp(
        transmute([]u8)string("1970-01-01 00:00:00.123"),
        transmute([]u8)string("yyyy-MM-dd HH:mm:ss.SSS"),
    )
    testing.expect(t, ok, "parse_timestamp .SSS 1970-01-01 00:00:00.123 should succeed")
    testing.expect(t, micros == 123_000, fmt.tprintf("0.123s → expected 123000, got %d", micros))
}

@test
test_parse_timestamp_iso_t :: proc(t: ^testing.T) {
    // 1970-01-01T00:00:00 → 0 micros
    micros, ok := dt.parse_timestamp(
        transmute([]u8)string("1970-01-01T00:00:00"),
        transmute([]u8)string("yyyy-MM-dd'T'HH:mm:ss"),
    )
    testing.expect(t, ok, "parse_timestamp T-sep 1970-01-01T00:00:00 should succeed")
    testing.expect(t, micros == 0, fmt.tprintf("epoch T-sep → expected 0, got %d", micros))

    // 2026-05-23T14:30:00 — same value as space-sep test
    micros, ok = dt.parse_timestamp(
        transmute([]u8)string("2026-05-23T14:30:00"),
        transmute([]u8)string("yyyy-MM-dd'T'HH:mm:ss"),
    )
    testing.expect(t, ok, "parse_timestamp T-sep 2026-05-23T14:30:00 should succeed")
    testing.expect(t, micros == 1779546600000000,
        fmt.tprintf("2026-05-23T14:30:00 → expected 1779546600000000, got %d", micros))
}

@test
test_parse_timestamp_malformed :: proc(t: ^testing.T) {
    // Wrong separator (space vs T)
    _, ok := dt.parse_timestamp(
        transmute([]u8)string("2026-05-23X14:30:00"),
        transmute([]u8)string("yyyy-MM-dd'T'HH:mm:ss"),
    )
    testing.expect(t, !ok, "Wrong separator should fail")

    // Wrong length
    _, ok = dt.parse_timestamp(
        transmute([]u8)string("2026-05-23 14:30"),
        transmute([]u8)string("yyyy-MM-dd HH:mm:ss"),
    )
    testing.expect(t, !ok, "Too short timestamp should fail")

    // Unsupported format
    _, ok = dt.parse_timestamp(
        transmute([]u8)string("2026-05-23 14:30:00"),
        transmute([]u8)string("yyyy/MM/dd HH:mm:ss"),
    )
    testing.expect(t, !ok, "Unsupported format should fail")
}

// ---------------------------------------------------------------------------
// Per-column null sentinel tests via parse_field_flat
// ---------------------------------------------------------------------------

// make_test_engine builds a minimal engine for flat-parse tests.
// arena_buf must remain alive for the duration of the test.
// Mirrors the fixate_initialize pattern: copies the arena into the engine
// and re-derives the allocator from the engine-owned copy.
make_test_engine :: proc(arena_buf: []u8, blank_as_null: bool) -> ^eng.EngineInstance {
    temp_arena: mem.Arena
    mem.arena_init(&temp_arena, arena_buf)
    allocator := mem.arena_allocator(&temp_arena)
    engine_inst, _ := new(eng.EngineInstance, allocator)
    // Copy arena into the engine-owned field and re-derive allocator from that copy.
    engine_inst.arena = temp_arena
    engine_inst.allocator = mem.arena_allocator(&engine_inst.arena)
    engine_inst.config.blank_as_null = blank_as_null
    engine_inst.config.null_guard_len = 0
    engine_inst.config.null_guard = nil
    engine_inst.config.zero_numerics_as_null = false
    engine_inst.config.decimal_rounding_mode = .HalfUp
    // Set precomputed values that row_writer_init checks.
    engine_inst.null_bitset_size = 8     // (1 field + 63)/64 * 8
    engine_inst.initial_var_offset = 16  // 8 (null bitset) + 1 field * 8
    engine_inst.fixed_bounds_safe = false
    // parse_field_flat now invokes parse kernels through engine.dispatch.
    engine_inst.dispatch = eng.Dispatch{
        char_search   = sh.char_search_select(),
        parse_long    = wr.parse_long_fast,
        parse_f64     = wr.parse_f64_default,
        parse_decimal = dec.parse_decimal_fast,
    }
    return engine_inst
}

// init_row_writer_for_test initializes a row writer for 1 field without needing
// a blueprint pointer in the engine (avoids nil-deref in row_writer_init).
init_row_writer_for_test :: proc(writer: ^wr.UnsafeRowWriter, buf: []u8) {
    wr.row_writer_init(writer, buf, 1, nil)
    // row_writer_init with nil engine computes null_bitset_size and initial_var_offset
    // from field_count, so no extra setup needed.
}

@test
test_null_sentinel_per_column :: proc(t: ^testing.T) {
    arena_buf := make([]u8, 64*1024)
    defer delete(arena_buf)
    engine_inst := make_test_engine(arena_buf, false)

    // null sentinel = "NULL"
    null_sentinel := []u8{'N', 'U', 'L', 'L'}

    // Build ParseInstruction for a String field at offset 0, length 10.
    inst := bp.ParseInstruction{
        type_code       = .String,
        src_offset      = 0,
        src_length      = 10,
        dst_field       = 0,
        null_value_ptr  = raw_data(null_sentinel),
        null_value_len  = 4,
    }
    insts := []bp.ParseInstruction{inst}

    // Record containing "NULL      " (padded to 10 bytes).
    record := []u8{'N', 'U', 'L', 'L', ' ', ' ', ' ', ' ', ' ', ' '}

    row_buf := make([]u8, 256)
    defer delete(row_buf)

    writer_inst: wr.UnsafeRowWriter
    init_row_writer_for_test(&writer_inst, row_buf)

    ok := wr.parse_field_flat(engine_inst, record, &insts[0], &writer_inst, insts)
    testing.expect(t, ok, "parse_field_flat should return ok=true for null sentinel")

    // Bit 0 of the null bitset (at byte 0) should be set.
    null_word := (transmute(^u64)&row_buf[0])^
    testing.expect(t, (null_word & 1) == 1,
        "Field 0 should be null when value matches null_value sentinel")
}

@test
test_null_sentinel_non_matching :: proc(t: ^testing.T) {
    arena_buf := make([]u8, 64*1024)
    defer delete(arena_buf)
    engine_inst := make_test_engine(arena_buf, false)

    null_sentinel := []u8{'N', 'U', 'L', 'L'}

    inst := bp.ParseInstruction{
        type_code       = .Int,
        src_offset      = 0,
        src_length      = 5,
        dst_field       = 0,
        null_value_ptr  = raw_data(null_sentinel),
        null_value_len  = 4,
    }
    insts := []bp.ParseInstruction{inst}

    // Record containing "  42 " (not "NULL"), should parse as integer 42.
    record := []u8{' ', ' ', '4', '2', ' '}

    row_buf := make([]u8, 256)
    defer delete(row_buf)

    writer_inst: wr.UnsafeRowWriter
    init_row_writer_for_test(&writer_inst, row_buf)

    ok := wr.parse_field_flat(engine_inst, record, &insts[0], &writer_inst, insts)
    testing.expect(t, ok, "parse_field_flat should succeed for non-null value")

    // Null bit should be clear.
    null_word := (transmute(^u64)&row_buf[0])^
    testing.expect(t, (null_word & 1) == 0, "Field 0 should NOT be null when value differs from sentinel")

    // Value should be 42.
    val := (transmute(^i64)&row_buf[8])^
    testing.expect(t, val == 42, fmt.tprintf("Expected 42, got %d", val))
}

// ---------------------------------------------------------------------------
// Date field parsing via parse_field_flat
// ---------------------------------------------------------------------------
@test
test_parse_field_flat_date_format :: proc(t: ^testing.T) {
    arena_buf := make([]u8, 64*1024)
    defer delete(arena_buf)
    engine_inst := make_test_engine(arena_buf, false)

    format_str := []u8{'y', 'y', 'y', 'y', '-', 'M', 'M', '-', 'd', 'd'}  // "yyyy-MM-dd"

    inst := bp.ParseInstruction{
        type_code   = .Date,
        src_offset  = 0,
        src_length  = 10,
        dst_field   = 0,
        format_ptr  = raw_data(format_str),
        format_len  = u32(len(format_str)),
    }
    insts := []bp.ParseInstruction{inst}

    // "1970-01-01" → epoch day 0
    record := transmute([]u8)string("1970-01-01")

    row_buf := make([]u8, 256)
    defer delete(row_buf)

    writer_inst: wr.UnsafeRowWriter
    init_row_writer_for_test(&writer_inst, row_buf)

    ok := wr.parse_field_flat(engine_inst, record, &insts[0], &writer_inst, insts)
    testing.expect(t, ok, "parse_field_flat Date should succeed")

    null_word := (transmute(^u64)&row_buf[0])^
    testing.expect(t, (null_word & 1) == 0, "Date field should not be null")

    val := (transmute(^i64)&row_buf[8])^
    testing.expect(t, val == 0, fmt.tprintf("1970-01-01 → expected 0 epoch days, got %d", val))
}

@test
test_parse_field_flat_date_format_known :: proc(t: ^testing.T) {
    arena_buf := make([]u8, 64*1024)
    defer delete(arena_buf)
    engine_inst := make_test_engine(arena_buf, false)

    format_str := []u8{'y', 'y', 'y', 'y', '-', 'M', 'M', '-', 'd', 'd'}

    inst := bp.ParseInstruction{
        type_code   = .Date,
        src_offset  = 0,
        src_length  = 10,
        dst_field   = 0,
        format_ptr  = raw_data(format_str),
        format_len  = u32(len(format_str)),
    }
    insts := []bp.ParseInstruction{inst}

    record := transmute([]u8)string("2026-05-23")

    row_buf := make([]u8, 256)
    defer delete(row_buf)

    writer_inst: wr.UnsafeRowWriter
    init_row_writer_for_test(&writer_inst, row_buf)

    ok := wr.parse_field_flat(engine_inst, record, &insts[0], &writer_inst, insts)
    testing.expect(t, ok, "parse_field_flat Date 2026-05-23 should succeed")

    val := (transmute(^i64)&row_buf[8])^
    testing.expect(t, val == 20596,
        fmt.tprintf("2026-05-23 → expected 20596 epoch days, got %d", val))
}

// ---------------------------------------------------------------------------
// Timestamp field parsing via parse_field_flat
// ---------------------------------------------------------------------------
@test
test_parse_field_flat_timestamp_format :: proc(t: ^testing.T) {
    arena_buf := make([]u8, 64*1024)
    defer delete(arena_buf)
    engine_inst := make_test_engine(arena_buf, false)

    format_str := transmute([]u8)string("yyyy-MM-dd HH:mm:ss")

    inst := bp.ParseInstruction{
        type_code   = .Timestamp,
        src_offset  = 0,
        src_length  = 19,
        dst_field   = 0,
        format_ptr  = raw_data(format_str),
        format_len  = u32(len(format_str)),
    }
    insts := []bp.ParseInstruction{inst}

    record := transmute([]u8)string("1970-01-01 00:00:01")

    row_buf := make([]u8, 256)
    defer delete(row_buf)

    writer_inst: wr.UnsafeRowWriter
    init_row_writer_for_test(&writer_inst, row_buf)

    ok := wr.parse_field_flat(engine_inst, record, &insts[0], &writer_inst, insts)
    testing.expect(t, ok, "parse_field_flat Timestamp should succeed")

    null_word := (transmute(^u64)&row_buf[0])^
    testing.expect(t, (null_word & 1) == 0, "Timestamp field should not be null")

    val := (transmute(^i64)&row_buf[8])^
    testing.expect(t, val == 1_000_000,
        fmt.tprintf("1970-01-01 00:00:01 → expected 1000000 micros, got %d", val))
}
