package fixate

import "core:testing"
import "core:fmt"
import "core:mem"
import "core:time"
import "core:sys/info"
import "core:strconv"

import bp "./blueprint"
import rb "./ring_buffer"
import sh "./search"
import dec "./decimal"
import eng "./engine"
import wr "./writer"
import ag "./aggregate"
import dt "./datetime"

@test
test_unsafe_row_encoding :: proc(t: ^testing.T) {
    buffer := make([]u8, 128)
    defer delete(buffer)
    
    writer_inst: wr.UnsafeRowWriter
    wr.row_writer_init(&writer_inst, buffer, 3) // 3 fields: Int, Long, String
    
    wr.row_writer_write_int(&writer_inst, 0, 42)
    wr.row_writer_write_long(&writer_inst, 1, 999999)
    wr.row_writer_write_string(&writer_inst, 2, transmute([]u8)string("hello"), 0)
    
    size := wr.row_writer_get_size(&writer_inst)
    testing.expect(t, size == 32 + 8, fmt.tprintf("Expected size 40, got %d", size))
    
    f0_val := (transmute(^i64)&buffer[8])^
    testing.expect(t, f0_val == 42, fmt.tprintf("Expected Field 0 = 42, got %d", f0_val))
    
    f1_val := (transmute(^i64)&buffer[16])^
    testing.expect(t, f1_val == 999999, fmt.tprintf("Expected Field 1 = 999999, got %d", f1_val))
    
    f2_val := (transmute(^u64)&buffer[24])^
    offset := f2_val >> 32
    length := f2_val & 0xFFFFFFFF
    testing.expect(t, offset == 32, fmt.tprintf("Expected offset 32, got %d", offset))
    testing.expect(t, length == 5, fmt.tprintf("Expected length 5, got %d", length))
    
    str_val := string(buffer[32:37])
    testing.expect(t, str_val == "hello", fmt.tprintf("Expected string 'hello', got '%s'", str_val))
}

@test
test_ring_buffer_math :: proc(t: ^testing.T) {
    rb1: rb.RingBuffer1Header
    rb1.capacity = 100
    rb1.write_ptr = 40
    rb1.read_ptr = 10
    
    testing.expect(t, rb.rb1_unread_data(&rb1) == 30, "Expected unread 30")
    testing.expect(t, rb.rb1_space_available(&rb1) == 70, "Expected space available 70")
}

@test
test_end_to_end_decompression_and_parsing :: proc(t: ^testing.T) {
    saved_context := context
    
    children := [2]bp.FieldDefinition {
        { type_code = .String, offset = 0, length = 5 },
        { type_code = .Int, offset = 5, length = 5 },
    }
    
    blueprint := bp.FieldDefinition {
        type_code = .Struct,
        offset = 0,
        length = 10,
        nested_fields = transmute([^]bp.FieldDefinition)&children[0],
        field_count = 2,
    }
    
    config := eng.EngineConfig {
        mode = .FailFast,
        blank_as_null = true,
        zero_numerics_as_null = false,
        compressed = true,
        null_guard = nil,
        null_guard_len = 0,
        corrupt_field_idx = -1,
        record_length = 0,
        header_field_idx = -1,
        trailer_field_idx = -1,
        record_type_col_idx = -1,
    }
    
    gzip_data := [31]u8{
        0x1f, 0x8b, 0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02, 0xff,
        0x33, 0x34, 0x32, 0x36, 0x31, 0x35, 0x33, 0xb7, 0xb0, 0x34,
        0xe0, 0x02, 0x00, 0xca, 0x0d, 0x91, 0xe2, 0x0b, 0x00, 0x00,
        0x00,
    }
    
    size := fixate_get_required_memory_size(&blueprint, nil, nil, &config, 1024, 0, 0, nil, 1024 * 1024)
    arena_buf := make([]u8, size)
    defer delete(arena_buf)

    engine_ptr := fixate_initialize(&blueprint, nil, nil, &config, 1024, '\n', raw_data(arena_buf), len(arena_buf), 0, 0, nil, 1024 * 1024)
    context = saved_context
    testing.expect(t, engine_ptr != nil, "Expected non-nil engine handle")
    
    rb1_addr := fixate_get_raw_buffer_address(engine_ptr)
    rb1_hdr := transmute(^rb.RingBuffer1Header)rb1_addr
    rb1_data_ptr := rawptr(uintptr(rb1_addr) + uintptr(size_of(rb.RingBuffer1Header)))
    
    mem.copy(rb1_data_ptr, &gzip_data[0], len(gzip_data))
    rb1_hdr.write_ptr = i64(len(gzip_data))
    
    fixate_notify_pushed(engine_ptr)
    fixate_signal_eof(engine_ptr)
    
    out_size: i32
    row_addr := fixate_next_row(engine_ptr, &out_size)
    testing.expect(t, row_addr != nil, "Expected non-nil row address")
    testing.expect(t, out_size > 0, fmt.tprintf("Expected size > 0, got %d", out_size))
    
    if row_addr != nil && out_size > 0 {
        row_mem := (transmute([^]u8)row_addr)[:out_size]
        
        f0_val := (transmute(^u64)&row_mem[8])^
        offset := f0_val >> 32
        length := f0_val & 0xFFFFFFFF
        testing.expect(t, offset == 24, fmt.tprintf("Expected offset 24, got %d", offset))
        testing.expect(t, length == 5, fmt.tprintf("Expected length 5, got %d", length))
        
        str_val := string(row_mem[24:29])
        testing.expect(t, str_val == "12345", fmt.tprintf("Expected '12345', got '%s'", str_val))
        
        f1_val := (transmute(^i64)&row_mem[16])^
        testing.expect(t, f1_val == 67890, fmt.tprintf("Expected 67890, got %d", f1_val))
    }
    
    fixate_destroy(engine_ptr)
    context = saved_context
}

@test
test_end_to_end_plaintext_parsing :: proc(t: ^testing.T) {
    // Mirrors the decompression test but with compressed = false: the raw record bytes
    // are pushed directly into RB1 and copied through verbatim (no zlib). The decompressed
    // payload of the gzip test is the record "1234567890\n".
    saved_context := context

    children := [2]bp.FieldDefinition {
        { type_code = .String, offset = 0, length = 5 },
        { type_code = .Int, offset = 5, length = 5 },
    }

    blueprint := bp.FieldDefinition {
        type_code = .Struct,
        offset = 0,
        length = 10,
        nested_fields = transmute([^]bp.FieldDefinition)&children[0],
        field_count = 2,
    }

    config := eng.EngineConfig {
        mode = .FailFast,
        blank_as_null = true,
        zero_numerics_as_null = false,
        compressed = false, // plaintext: copy path, decompressor never initialized
        null_guard = nil,
        null_guard_len = 0,
        corrupt_field_idx = -1,
        record_length = 0,
        header_field_idx = -1,
        trailer_field_idx = -1,
        record_type_col_idx = -1,
    }

    plain_data := transmute([]u8)string("1234567890\n")

    size := fixate_get_required_memory_size(&blueprint, nil, nil, &config, 1024, 0, 0, nil, 1024 * 1024)
    arena_buf := make([]u8, size)
    defer delete(arena_buf)

    engine_ptr := fixate_initialize(&blueprint, nil, nil, &config, 1024, '\n', raw_data(arena_buf), len(arena_buf), 0, 0, nil, 1024 * 1024)
    context = saved_context
    testing.expect(t, engine_ptr != nil, "Expected non-nil engine handle")

    rb1_addr := fixate_get_raw_buffer_address(engine_ptr)
    rb1_hdr := transmute(^rb.RingBuffer1Header)rb1_addr
    rb1_data_ptr := rawptr(uintptr(rb1_addr) + uintptr(size_of(rb.RingBuffer1Header)))

    mem.copy(rb1_data_ptr, &plain_data[0], len(plain_data))
    rb1_hdr.write_ptr = i64(len(plain_data))

    fixate_notify_pushed(engine_ptr)
    fixate_signal_eof(engine_ptr)

    out_size: i32
    row_addr := fixate_next_row(engine_ptr, &out_size)
    testing.expect(t, row_addr != nil, "Expected non-nil row address")
    testing.expect(t, out_size > 0, fmt.tprintf("Expected size > 0, got %d", out_size))

    if row_addr != nil && out_size > 0 {
        row_mem := (transmute([^]u8)row_addr)[:out_size]

        f0_val := (transmute(^u64)&row_mem[8])^
        offset := f0_val >> 32
        length := f0_val & 0xFFFFFFFF
        testing.expect(t, offset == 24, fmt.tprintf("Expected offset 24, got %d", offset))
        testing.expect(t, length == 5, fmt.tprintf("Expected length 5, got %d", length))

        str_val := string(row_mem[24:29])
        testing.expect(t, str_val == "12345", fmt.tprintf("Expected '12345', got '%s'", str_val))

        f1_val := (transmute(^i64)&row_mem[16])^
        testing.expect(t, f1_val == 67890, fmt.tprintf("Expected 67890, got %d", f1_val))
    }

    fixate_destroy(engine_ptr)
    context = saved_context
}

// ---------------------------------------------------------------------------
// Test: parse_long_fast SWAR path — values must match the scalar result across
// chunk boundaries (8/16-digit), partial chunks, signs, overflow, and non-digits.
// ---------------------------------------------------------------------------
@test
test_parse_long_fast_swar :: proc(t: ^testing.T) {
    Case :: struct { in_: string, want: i64, ok: bool }
    cases := []Case{
        {"0", 0, true},
        {"7", 7, true},
        {"1234567", 1234567, true},                       // 7 digits: scalar only
        {"12345678", 12345678, true},                     // exactly one SWAR chunk
        {"123456789", 123456789, true},                   // chunk + 1 tail
        {"1000000001", 1000000001, true},                 // chunk + 2 tail (benchmark long)
        {"1234567890123456", 1234567890123456, true},     // two full SWAR chunks
        {"000000000000000042", 42, true},                 // 18 digits, leading zeros
        {"999999999999999999", 999999999999999999, true}, // 18 nines (fast path max)
        {"-12345678", -12345678, true},                   // sign + chunk
        {"+12345678", 12345678, true},
        {"9223372036854775807", 9223372036854775807, true},   // i64 max (19 digits, checked)
        {"-9223372036854775808", min(i64), true},             // i64 min
        {"9223372036854775808", 0, false},                    // i64 max + 1 -> overflow
        {"1234x678", 0, false},                               // non-digit inside a chunk
        {"123456789012345a", 0, false},                       // non-digit after a full chunk
        {"", 0, false},
    }
    for c in cases {
        got, ok := wr.parse_long_fast(transmute([]u8)c.in_)
        testing.expect(t, ok == c.ok, fmt.tprintf("parse_long_fast(%q): ok=%v want %v", c.in_, ok, c.ok))
        if c.ok {
            testing.expect(t, got == c.want, fmt.tprintf("parse_long_fast(%q)=%d want %d", c.in_, got, c.want))
        }
    }
}

// ---------------------------------------------------------------------------
// Test: parse_f64_fast must be bit-identical to strconv.parse_f64 (the fallback)
// — the Clinger fast path is correctly rounded, and everything else defers to strconv.
// ---------------------------------------------------------------------------
@test
test_parse_f64_fast :: proc(t: ^testing.T) {
    check :: proc(t: ^testing.T, s: string) {
        fast, ok1 := wr.parse_f64_fast(transmute([]u8)s)
        ref, ok2 := strconv.parse_f64(s)
        testing.expect(t, ok1 == ok2, fmt.tprintf("parse_f64_fast(%q): ok=%v want %v", s, ok1, ok2))
        if ok2 {
            testing.expect(t, transmute(u64)fast == transmute(u64)ref,
                fmt.tprintf("parse_f64_fast(%q)=%v want %v (bit mismatch)", s, fast, ref))
        }
    }
    fixed := []string{
        "0", "0.0", "5", "5.0", "-5", "123.456789", "-123.456789", "12.345678",
        "+1.5", "0.000001", "999999999999999", "12345.6789", ".5", "100.0", "0.50",
        // Fast-path envelope edges + fallback cases (>15 digits, exponent, huge scale):
        "1.5e3", "1E10", "1000000000000000.5", "1234567890123456789", "0.00000000000000000001",
    }
    for s in fixed do check(t, s)

    // Sweep exact decimal strings (the string is exact, so this validates parity for
    // whatever value it denotes regardless of magnitude).
    for a in 0 ..= 499 {
        for b in 0 ..= 9 {
            check(t, fmt.tprintf("%d.%06d", a * 13 + b, b * 111111))
        }
    }
}

@test
test_char_search :: proc(t: ^testing.T) {
    buf := make([]u8, 100)
    defer delete(buf)
    
    for i in 0..<100 {
        buf[i] = 'a'
    }
    
    testing.expect(t, sh.char_search_dispatch(raw_data(buf), 'b', 100) == -1, "Expected -1 for missing char")
    
    buf[5] = 'b'
    buf[18] = 'c'
    buf[45] = 'd'
    buf[95] = 'e'
    
    testing.expect(t, sh.char_search_dispatch(raw_data(buf), 'b', 100) == 5, "Expected 5")
    testing.expect(t, sh.char_search_dispatch(raw_data(buf), 'c', 100) == 18, "Expected 18")
    testing.expect(t, sh.char_search_dispatch(raw_data(buf), 'd', 100) == 45, "Expected 45")
    testing.expect(t, sh.char_search_dispatch(raw_data(buf), 'e', 100) == 95, "Expected 95")
    
    testing.expect(t, sh.char_search_dispatch(raw_data(buf), 'c', 10) == -1, "Expected -1 when searching short prefix")
    testing.expect(t, sh.char_search_dispatch(raw_data(buf), 'c', 20) == 18, "Expected 18 when searching prefix containing index 18")
    
    testing.expect(t, sh.char_search_avx2(raw_data(buf), 'd', 100) == 45, "AVX2: Expected 45")
    testing.expect(t, sh.char_search_simd128(raw_data(buf), 'd', 100) == 45, "SIMD128: Expected 45")
    testing.expect(t, sh.char_search_scalar(raw_data(buf), 'd', 100) == 45, "Scalar: Expected 45")
    
    testing.expect(t, sh.char_search_avx2(raw_data(buf), 'z', 100) == -1, "AVX2: Expected -1")
    testing.expect(t, sh.char_search_simd128(raw_data(buf), 'z', 100) == -1, "SIMD128: Expected -1")
    testing.expect(t, sh.char_search_scalar(raw_data(buf), 'z', 100) == -1, "Scalar: Expected -1")

    // AVX-512 path: only exercised on hosts that support it (the proc contains avx512
    // instructions that would fault on a CPU without avx512f+avx512bw).
    when ODIN_ARCH == .amd64 {
        feats := info.cpu_features()
        if .avx512f in feats && .avx512bw in feats && .avx512vl in feats {
            testing.expect(t, sh.char_search_avx512(raw_data(buf), 'b', 100) == 5,  "AVX512: Expected 5")
            testing.expect(t, sh.char_search_avx512(raw_data(buf), 'd', 100) == 45, "AVX512: Expected 45")
            testing.expect(t, sh.char_search_avx512(raw_data(buf), 'e', 100) == 95, "AVX512: Expected 95")
            testing.expect(t, sh.char_search_avx512(raw_data(buf), 'z', 100) == -1, "AVX512: Expected -1")
        }
    }
}

@test
test_decimal_parsing :: proc(t: ^testing.T) {
    val, ok := dec.parse_decimal_fast(transmute([]u8)string("123.45"), 5, 2, 0)
    testing.expect(t, ok, "Expected parse success")
    testing.expect(t, val == 12345, fmt.tprintf("Expected 12345, got %d", val))
    
    val, ok = dec.parse_decimal_fast(transmute([]u8)string(" -12.0 "), 4, 2, 0)
    testing.expect(t, ok, "Expected parse success with whitespace")
    testing.expect(t, val == -1200, fmt.tprintf("Expected -1200, got %d", val))
    
    val, ok = dec.parse_decimal_fast(transmute([]u8)string("0.005"), 3, 3, 0)
    testing.expect(t, ok, "Expected parse success")
    testing.expect(t, val == 5, fmt.tprintf("Expected 5, got %d", val))

    // HALF_UP rounding on a discarded digit (i64 fast path).
    val, ok = dec.parse_decimal_fast(transmute([]u8)string("1.005"), 5, 2, 0)
    testing.expect(t, ok, "Expected parse success")
    testing.expect(t, val == 101, fmt.tprintf("Expected 101 (1.005 -> 1.01), got %d", val))

    // Dispatch boundary: precision 18 uses the i64 path; largest 18-digit unscaled value.
    val, ok = dec.parse_decimal_fast(transmute([]u8)string("999999999999999999"), 18, 0, 0)
    testing.expect(t, ok, "Expected parse success at precision 18 (i64 path)")
    testing.expect(t, val == 999999999999999999, fmt.tprintf("Expected 999999999999999999, got %d", val))

    // precision 19 crosses into the i128 path; value exceeds i64 max (~9.22e18).
    val, ok = dec.parse_decimal_fast(transmute([]u8)string("9999999999999999999"), 19, 0, 0)
    testing.expect(t, ok, "Expected parse success at precision 19 (i128 path)")
    testing.expect(t, val == 9999999999999999999, fmt.tprintf("Expected 9999999999999999999, got %d", val))

    // Large i128-only value with scale, matching the Scala large-decimal test.
    val, ok = dec.parse_decimal_fast(transmute([]u8)string("-12345678901234.5678"), 25, 4, 0)
    testing.expect(t, ok, "Expected parse success for large negative decimal")
    testing.expect(t, val == -123456789012345678, fmt.tprintf("Expected -123456789012345678, got %d", val))

    buf: [16]u8
    
    len_0 := dec.i128_to_biginteger_bytes(0, buf[:])
    testing.expect(t, len_0 == 1, fmt.tprintf("Expected length 1, got %d", len_0))
    testing.expect(t, buf[0] == 0x00, "Expected byte 0x00")
    
    len_128 := dec.i128_to_biginteger_bytes(128, buf[:])
    testing.expect(t, len_128 == 2, fmt.tprintf("Expected length 2, got %d", len_128))
    testing.expect(t, buf[0] == 0x00 && buf[1] == 0x80, "Expected bytes [0x00, 0x80]")
    
    len_neg128 := dec.i128_to_biginteger_bytes(-128, buf[:])
    testing.expect(t, len_neg128 == 1, fmt.tprintf("Expected length 1, got %d", len_neg128))
    testing.expect(t, buf[0] == 0x80, "Expected byte 0x80")
}

// ---------------------------------------------------------------------------
// Helper: build a minimal EngineInstance in a local arena for aggregate tests.
// ---------------------------------------------------------------------------
make_agg_engine :: proc(defs: []eng.FixateAggDef) -> (engine_inst: ^eng.EngineInstance, arena_buf: []u8) {
    arena_buf = make([]u8, 1024*1024)
    temp_arena: mem.Arena
    mem.arena_init(&temp_arena, arena_buf)
    allocator := mem.arena_allocator(&temp_arena)

    engine_inst, _ = new(eng.EngineInstance, allocator)
    engine_inst.arena = temp_arena
    engine_inst.allocator = allocator

    // Minimal config: blank_as_null=true, no null guard.
    engine_inst.config.blank_as_null = true
    engine_inst.config.null_guard_len = 0
    engine_inst.config.null_guard = nil
    engine_inst.config.decimal_rounding_mode = .HalfUp

    // Populate the kernel dispatch table (normally done by fixate_initialize); the agg
    // path now invokes parse kernels through engine.dispatch.
    engine_inst.dispatch = eng.Dispatch{
        char_search   = sh.char_search_select(),
        parse_long    = wr.parse_long_fast,
        parse_f64     = wr.parse_f64_fast,
        parse_decimal = dec.parse_decimal_fast,
    }

    // Copy agg defs into the inline fixed-capacity arrays (no allocation).
    n := len(defs)
    if n > eng.MAX_AGGS do n = eng.MAX_AGGS
    mem.copy(&engine_inst.agg_defs[0], raw_data(defs), n * size_of(eng.FixateAggDef))
    for i in 0..<n {
        engine_inst.agg_states[i] = {}
    }
    engine_inst.agg_count = i32(n)
    engine_inst.agg_mode = true
    engine_inst.agg_emitted = false

    // Allocate a row_buffer large enough for the partial row.
    engine_inst.row_buffer = make([]u8, 4096, allocator)

    return engine_inst, arena_buf
}

// ---------------------------------------------------------------------------
// Test: FixateAggDef layout is exactly 32 bytes (matches the Scala FFI writer).
// ---------------------------------------------------------------------------
@test
test_agg_def_size :: proc(t: ^testing.T) {
    testing.expect(t, size_of(eng.FixateAggDef) == 48,
        fmt.tprintf("Expected FixateAggDef size 48, got %d", size_of(eng.FixateAggDef)))
    // Verify field offsets using offset_of.
    testing.expect(t, offset_of(eng.FixateAggDef, op)             == 0,  "op offset != 0")
    testing.expect(t, offset_of(eng.FixateAggDef, type_code)      == 1,  "type_code offset != 1")
    testing.expect(t, offset_of(eng.FixateAggDef, precision)      == 2,  "precision offset != 2")
    testing.expect(t, offset_of(eng.FixateAggDef, scale)          == 3,  "scale offset != 3")
    testing.expect(t, offset_of(eng.FixateAggDef, src_offset)     == 4,  "src_offset offset != 4")
    testing.expect(t, offset_of(eng.FixateAggDef, src_length)     == 8,  "src_length offset != 8")
    testing.expect(t, offset_of(eng.FixateAggDef, null_value_len) == 12, "null_value_len offset != 12")
    testing.expect(t, offset_of(eng.FixateAggDef, null_value_ptr) == 16, "null_value_ptr offset != 16")
    testing.expect(t, offset_of(eng.FixateAggDef, format_len)     == 24, "format_len offset != 24")
    testing.expect(t, offset_of(eng.FixateAggDef, format_ptr)     == 32, "format_ptr offset != 32")
    testing.expect(t, offset_of(eng.FixateAggDef, _padding)       == 40, "_padding offset != 40")
}

// ---------------------------------------------------------------------------
// Test: COUNT(*) increments unconditionally, including blanks.
// ---------------------------------------------------------------------------
@test
test_agg_count_star :: proc(t: ^testing.T) {
    defs := []eng.FixateAggDef{
        { op = 0, type_code = u8(bp.FieldType.Long), src_offset = 0, src_length = 5 },
    }
    engine_inst, arena_buf := make_agg_engine(defs)
    defer delete(arena_buf)

    // Feed three records (blanks count too).
    ag.agg_update_record(engine_inst, transmute([]u8)string("     "))
    ag.agg_update_record(engine_inst, transmute([]u8)string("00042"))
    ag.agg_update_record(engine_inst, transmute([]u8)string("00099"))

    testing.expect(t, engine_inst.agg_states[0].acc_i64 == 3,
        fmt.tprintf("COUNT(*): expected 3, got %d", engine_inst.agg_states[0].acc_i64))

    // Emit and verify partial row.
    ag.agg_emit_partial(engine_inst)
    testing.expect(t, engine_inst.row_ready, "row_ready should be true after agg_emit_partial")

    row := engine_inst.row_buffer
    null_bitset_size := (1 + 63) / 64 * 8  // 8 bytes for 1 field
    slot_ptr := transmute(^i64)&row[null_bitset_size]
    testing.expect(t, slot_ptr^ == 3, fmt.tprintf("Emitted COUNT(*) = %d, want 3", slot_ptr^))
}

// ---------------------------------------------------------------------------
// Test: SUM(int) -> LongType.
// ---------------------------------------------------------------------------
@test
test_agg_sum_int :: proc(t: ^testing.T) {
    defs := []eng.FixateAggDef{
        { op = 1, type_code = u8(bp.FieldType.Int), src_offset = 0, src_length = 5 },
    }
    engine_inst, arena_buf := make_agg_engine(defs)
    defer delete(arena_buf)

    ag.agg_update_record(engine_inst, transmute([]u8)string("   10"))
    ag.agg_update_record(engine_inst, transmute([]u8)string("   20"))
    ag.agg_update_record(engine_inst, transmute([]u8)string("   30"))

    testing.expect(t, engine_inst.agg_states[0].acc_i64 == 60,
        fmt.tprintf("SUM int accumulator: expected 60, got %d", engine_inst.agg_states[0].acc_i64))
    testing.expect(t, engine_inst.agg_states[0].seen, "seen should be true after non-null rows")

    ag.agg_emit_partial(engine_inst)
    row := engine_inst.row_buffer
    null_bitset_size := (1 + 63) / 64 * 8
    // Verify null bit is clear (not null).
    word_ptr := transmute(^u64)&row[0]
    testing.expect(t, (word_ptr^ & 1) == 0, "SUM result should not be null")
    slot_ptr := transmute(^i64)&row[null_bitset_size]
    testing.expect(t, slot_ptr^ == 60, fmt.tprintf("Emitted SUM(int) = %d, want 60", slot_ptr^))
}

// ---------------------------------------------------------------------------
// Test: per-column null_value sentinel rows are excluded from SUM (parity with
// the full-parse null definition).
// ---------------------------------------------------------------------------
@test
test_agg_sum_null_sentinel :: proc(t: ^testing.T) {
    sentinel := transmute([]u8)string("NA")
    defs := []eng.FixateAggDef{
        { op = 1, type_code = u8(bp.FieldType.Int), src_offset = 0, src_length = 5,
          null_value_ptr = raw_data(sentinel), null_value_len = 2 },
    }
    engine_inst, arena_buf := make_agg_engine(defs)
    defer delete(arena_buf)

    ag.agg_update_record(engine_inst, transmute([]u8)string("   10"))
    ag.agg_update_record(engine_inst, transmute([]u8)string("NA   "))  // sentinel -> null, skipped
    ag.agg_update_record(engine_inst, transmute([]u8)string("   20"))

    testing.expect(t, engine_inst.agg_states[0].acc_i64 == 30,
        fmt.tprintf("SUM with sentinel: expected 30, got %d", engine_inst.agg_states[0].acc_i64))
    testing.expect(t, engine_inst.agg_states[0].seen, "seen should be true after non-null rows")
}

// ---------------------------------------------------------------------------
// Test: zero_numerics_as_null excludes parsed-zero rows from COUNT(col) and SUM
// (parity with the full-parse null definition).
// ---------------------------------------------------------------------------
@test
test_agg_zero_as_null :: proc(t: ^testing.T) {
    defs := []eng.FixateAggDef{
        { op = 4, type_code = u8(bp.FieldType.Int), src_offset = 0, src_length = 5 }, // COUNT(col)
        { op = 1, type_code = u8(bp.FieldType.Int), src_offset = 0, src_length = 5 }, // SUM
    }
    engine_inst, arena_buf := make_agg_engine(defs)
    defer delete(arena_buf)
    engine_inst.config.zero_numerics_as_null = true

    ag.agg_update_record(engine_inst, transmute([]u8)string("   10"))
    ag.agg_update_record(engine_inst, transmute([]u8)string("00000"))  // zero -> null, skipped
    ag.agg_update_record(engine_inst, transmute([]u8)string("   20"))

    testing.expect(t, engine_inst.agg_states[0].acc_i64 == 2,
        fmt.tprintf("COUNT(col) zero-as-null: expected 2, got %d", engine_inst.agg_states[0].acc_i64))
    testing.expect(t, engine_inst.agg_states[1].acc_i64 == 30,
        fmt.tprintf("SUM zero-as-null: expected 30, got %d", engine_inst.agg_states[1].acc_i64))
}

// ---------------------------------------------------------------------------
// Test: MIN/MAX over a Boolean column (false < true).
// ---------------------------------------------------------------------------
@test
test_agg_boolean_minmax :: proc(t: ^testing.T) {
    defs := []eng.FixateAggDef{
        { op = 2, type_code = u8(bp.FieldType.Boolean), src_offset = 0, src_length = 5 }, // MIN
        { op = 3, type_code = u8(bp.FieldType.Boolean), src_offset = 0, src_length = 5 }, // MAX
    }
    engine_inst, arena_buf := make_agg_engine(defs)
    defer delete(arena_buf)

    ag.agg_update_record(engine_inst, transmute([]u8)string("true "))
    ag.agg_update_record(engine_inst, transmute([]u8)string("false"))
    ag.agg_update_record(engine_inst, transmute([]u8)string("true "))

    testing.expect(t, engine_inst.agg_states[0].acc_i64 == 0, "MIN(bool) should be false (0)")
    testing.expect(t, engine_inst.agg_states[1].acc_i64 == 1, "MAX(bool) should be true (1)")

    ag.agg_emit_partial(engine_inst)
    row := engine_inst.row_buffer
    null_bitset_size := (2 + 63) / 64 * 8
    min_slot := (transmute(^i64)&row[null_bitset_size])^
    max_slot := (transmute(^i64)&row[null_bitset_size + 8])^
    testing.expect(t, min_slot == 0, "emitted MIN(bool) should be 0/false")
    testing.expect(t, max_slot == 1, "emitted MAX(bool) should be 1/true")
}

// ---------------------------------------------------------------------------
// Test: MIN/MAX over a formatted Date column (compared as epoch days).
// ---------------------------------------------------------------------------
@test
test_agg_date_minmax :: proc(t: ^testing.T) {
    format := transmute([]u8)string("yyyy-MM-dd")
    defs := []eng.FixateAggDef{
        { op = 2, type_code = u8(bp.FieldType.Date), src_offset = 0, src_length = 10,
          format_ptr = raw_data(format), format_len = u32(len(format)) }, // MIN
        { op = 3, type_code = u8(bp.FieldType.Date), src_offset = 0, src_length = 10,
          format_ptr = raw_data(format), format_len = u32(len(format)) }, // MAX
    }
    engine_inst, arena_buf := make_agg_engine(defs)
    defer delete(arena_buf)

    ag.agg_update_record(engine_inst, transmute([]u8)string("2026-05-23"))
    ag.agg_update_record(engine_inst, transmute([]u8)string("2024-01-01"))
    ag.agg_update_record(engine_inst, transmute([]u8)string("2025-12-31"))

    exp_min, _ := dt.parse_date(transmute([]u8)string("2024-01-01"), format)
    exp_max, _ := dt.parse_date(transmute([]u8)string("2026-05-23"), format)
    testing.expect(t, engine_inst.agg_states[0].acc_i64 == i64(exp_min),
        fmt.tprintf("MIN(date) days = %d, want %d", engine_inst.agg_states[0].acc_i64, exp_min))
    testing.expect(t, engine_inst.agg_states[1].acc_i64 == i64(exp_max),
        fmt.tprintf("MAX(date) days = %d, want %d", engine_inst.agg_states[1].acc_i64, exp_max))
}

// ---------------------------------------------------------------------------
// Test: SUM(decimal, precision<=18) -> long in partial row.
// ---------------------------------------------------------------------------
@test
test_agg_sum_decimal_small :: proc(t: ^testing.T) {
    // precision=5, scale=2 → values like "12.34" → unscaled 1234
    // Output precision = 5+10 = 15 <= 18 → write_long
    defs := []eng.FixateAggDef{
        { op = 1, type_code = u8(bp.FieldType.Decimal), precision = 5, scale = 2, src_offset = 0, src_length = 6 },
    }
    engine_inst, arena_buf := make_agg_engine(defs)
    defer delete(arena_buf)

    ag.agg_update_record(engine_inst, transmute([]u8)string(" 12.34"))  // unscaled 1234
    ag.agg_update_record(engine_inst, transmute([]u8)string("  1.00"))  // unscaled  100
    ag.agg_update_record(engine_inst, transmute([]u8)string("  0.50"))  // unscaled   50

    // acc_i128 should be 1234 + 100 + 50 = 1384
    testing.expect(t, engine_inst.agg_states[0].acc_i128 == 1384,
        fmt.tprintf("SUM decimal acc_i128: expected 1384, got %d", engine_inst.agg_states[0].acc_i128))

    ag.agg_emit_partial(engine_inst)
    row := engine_inst.row_buffer
    null_bitset_size := (1 + 63) / 64 * 8
    slot_ptr := transmute(^i64)&row[null_bitset_size]
    testing.expect(t, slot_ptr^ == 1384, fmt.tprintf("Emitted SUM(decimal) = %d, want 1384", slot_ptr^))
}

// ---------------------------------------------------------------------------
// Test: MIN(int) and MAX(int).
// ---------------------------------------------------------------------------
@test
test_agg_min_max_int :: proc(t: ^testing.T) {
    defs := []eng.FixateAggDef{
        { op = 2, type_code = u8(bp.FieldType.Int), src_offset = 0, src_length = 5 },  // MIN
        { op = 3, type_code = u8(bp.FieldType.Int), src_offset = 0, src_length = 5 },  // MAX
    }
    engine_inst, arena_buf := make_agg_engine(defs)
    defer delete(arena_buf)

    ag.agg_update_record(engine_inst, transmute([]u8)string("  100"))
    ag.agg_update_record(engine_inst, transmute([]u8)string("  -50"))
    ag.agg_update_record(engine_inst, transmute([]u8)string("  200"))

    testing.expect(t, engine_inst.agg_states[0].acc_i64 == -50,
        fmt.tprintf("MIN acc: expected -50, got %d", engine_inst.agg_states[0].acc_i64))
    testing.expect(t, engine_inst.agg_states[1].acc_i64 == 200,
        fmt.tprintf("MAX acc: expected 200, got %d", engine_inst.agg_states[1].acc_i64))

    ag.agg_emit_partial(engine_inst)
    row := engine_inst.row_buffer
    // 2 fields: null_bitset_size = 8 bytes; slots at [8] and [16]
    null_bitset_size := (2 + 63) / 64 * 8  // 8
    min_slot := transmute(^i64)&row[null_bitset_size]
    max_slot := transmute(^i64)&row[null_bitset_size + 8]
    testing.expect(t, min_slot^ == -50, fmt.tprintf("Emitted MIN(int) = %d, want -50", min_slot^))
    testing.expect(t, max_slot^ == 200, fmt.tprintf("Emitted MAX(int) = %d, want 200", max_slot^))
}

// ---------------------------------------------------------------------------
// Test: MIN(decimal) and MAX(decimal).
// ---------------------------------------------------------------------------
@test
test_agg_min_max_decimal :: proc(t: ^testing.T) {
    // precision=5, scale=2; records are 6 bytes wide
    defs := []eng.FixateAggDef{
        { op = 2, type_code = u8(bp.FieldType.Decimal), precision = 5, scale = 2, src_offset = 0, src_length = 6 },
        { op = 3, type_code = u8(bp.FieldType.Decimal), precision = 5, scale = 2, src_offset = 0, src_length = 6 },
    }
    engine_inst, arena_buf := make_agg_engine(defs)
    defer delete(arena_buf)

    ag.agg_update_record(engine_inst, transmute([]u8)string(" 10.00"))  // 1000
    ag.agg_update_record(engine_inst, transmute([]u8)string("-05.50"))  // -550
    ag.agg_update_record(engine_inst, transmute([]u8)string(" 99.99"))  // 9999

    testing.expect(t, engine_inst.agg_states[0].acc_i128 == -550,
        fmt.tprintf("MIN decimal acc: expected -550, got %d", engine_inst.agg_states[0].acc_i128))
    testing.expect(t, engine_inst.agg_states[1].acc_i128 == 9999,
        fmt.tprintf("MAX decimal acc: expected 9999, got %d", engine_inst.agg_states[1].acc_i128))

    ag.agg_emit_partial(engine_inst)
    row := engine_inst.row_buffer
    null_bitset_size := (2 + 63) / 64 * 8  // 8
    min_slot := transmute(^i64)&row[null_bitset_size]
    max_slot := transmute(^i64)&row[null_bitset_size + 8]
    // precision=5 <= 18 → write_long path
    testing.expect(t, min_slot^ == -550, fmt.tprintf("Emitted MIN(decimal) = %d, want -550", min_slot^))
    testing.expect(t, max_slot^ == 9999, fmt.tprintf("Emitted MAX(decimal) = %d, want 9999", max_slot^))
}

// ---------------------------------------------------------------------------
// Test: All-null records → SUM / MIN / MAX emit NULL; COUNT(*) emits 0.
// ---------------------------------------------------------------------------
@test
test_agg_all_null :: proc(t: ^testing.T) {
    defs := []eng.FixateAggDef{
        { op = 0, type_code = u8(bp.FieldType.Long), src_offset = 0, src_length = 5 }, // COUNT(*)
        { op = 1, type_code = u8(bp.FieldType.Int),  src_offset = 0, src_length = 5 }, // SUM(int)
        { op = 2, type_code = u8(bp.FieldType.Int),  src_offset = 0, src_length = 5 }, // MIN(int)
        { op = 3, type_code = u8(bp.FieldType.Int),  src_offset = 0, src_length = 5 }, // MAX(int)
    }
    engine_inst, arena_buf := make_agg_engine(defs)
    defer delete(arena_buf)

    // Blank records: is_field_null=true since blank_as_null=true.
    ag.agg_update_record(engine_inst, transmute([]u8)string("     "))
    ag.agg_update_record(engine_inst, transmute([]u8)string("     "))

    // COUNT(*) should be 2 (ignores null).
    testing.expect(t, engine_inst.agg_states[0].acc_i64 == 2, "COUNT(*) should be 2")
    // SUM/MIN/MAX seen should be false.
    testing.expect(t, !engine_inst.agg_states[1].seen, "SUM seen should be false for all-null")
    testing.expect(t, !engine_inst.agg_states[2].seen, "MIN seen should be false for all-null")
    testing.expect(t, !engine_inst.agg_states[3].seen, "MAX seen should be false for all-null")

    ag.agg_emit_partial(engine_inst)
    row := engine_inst.row_buffer
    // 4 fields: null_bitset = 8 bytes
    null_bitset_size := (4 + 63) / 64 * 8  // 8

    // Read the null bitset word.
    null_word := (transmute(^u64)&row[0])^

    // Field 0 (COUNT*): bit 0 should be clear (not null).
    testing.expect(t, (null_word >> 0) & 1 == 0, "COUNT(*) should not be null")
    count_val := (transmute(^i64)&row[null_bitset_size])^
    testing.expect(t, count_val == 2, fmt.tprintf("COUNT(*) emitted %d, want 2", count_val))

    // Fields 1,2,3 (SUM/MIN/MAX) should have null bit set.
    testing.expect(t, (null_word >> 1) & 1 == 1, "SUM(int) should be null when all values are null")
    testing.expect(t, (null_word >> 2) & 1 == 1, "MIN(int) should be null when all values are null")
    testing.expect(t, (null_word >> 3) & 1 == 1, "MAX(int) should be null when all values are null")
}

// ---------------------------------------------------------------------------
// Test: COUNT(col) counts only non-null values.
// ---------------------------------------------------------------------------
@test
test_agg_count_col :: proc(t: ^testing.T) {
    defs := []eng.FixateAggDef{
        { op = 4, type_code = u8(bp.FieldType.Int), src_offset = 0, src_length = 5 },
    }
    engine_inst, arena_buf := make_agg_engine(defs)
    defer delete(arena_buf)

    ag.agg_update_record(engine_inst, transmute([]u8)string("   42"))  // non-null
    ag.agg_update_record(engine_inst, transmute([]u8)string("     "))  // null (blank_as_null)
    ag.agg_update_record(engine_inst, transmute([]u8)string("   99"))  // non-null

    testing.expect(t, engine_inst.agg_states[0].acc_i64 == 2,
        fmt.tprintf("COUNT(col): expected 2, got %d", engine_inst.agg_states[0].acc_i64))

    ag.agg_emit_partial(engine_inst)
    row := engine_inst.row_buffer
    null_bitset_size := (1 + 63) / 64 * 8
    slot_ptr := transmute(^i64)&row[null_bitset_size]
    testing.expect(t, slot_ptr^ == 2, fmt.tprintf("Emitted COUNT(col) = %d, want 2", slot_ptr^))
}

// ---------------------------------------------------------------------------
// Test: fixate_set_aggregates FFI path (end-to-end through the exported proc).
// ---------------------------------------------------------------------------
@test
test_agg_set_aggregates_ffi :: proc(t: ^testing.T) {
    saved_context := context

    // Minimal 5-byte fixed-width schema: one Int field.
    children := [1]bp.FieldDefinition{
        { type_code = .Int, offset = 0, length = 5 },
    }
    blueprint := bp.FieldDefinition{
        type_code    = .Struct,
        offset       = 0,
        length       = 5,
        nested_fields = transmute([^]bp.FieldDefinition)&children[0],
        field_count  = 1,
    }
    config := eng.EngineConfig{
        mode                  = .FailFast,
        blank_as_null         = true,
        zero_numerics_as_null = false,
        compressed            = true,
        null_guard            = nil,
        null_guard_len        = 0,
        corrupt_field_idx     = -1,
        record_length         = 0,
        header_field_idx      = -1,
        trailer_field_idx     = -1,
        record_type_col_idx   = -1,
    }

    // Two records " 0010\n 0020\n" gzip-compressed (window bits 47 = gzip, as used by the engine).
    // Generated with: printf " 0010\n 0020\n" | gzip -c | xxd
    gzip_data := [32]u8{
        0x1f, 0x8b, 0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x03,
        0x53, 0x30, 0x30, 0x30, 0x34, 0xe0, 0x52, 0x30, 0x30, 0x30,
        0x32, 0xe0, 0x02, 0x00, 0x13, 0xa7, 0x50, 0x75, 0x0c, 0x00,
        0x00, 0x00,
    }

    size := fixate_get_required_memory_size(&blueprint, nil, nil, &config, 4096, 0, 0, nil, 1024 * 1024)
    // Add extra space for the agg_defs and agg_states arrays allocated by fixate_set_aggregates.
    // AggState is 48 bytes (i128 alignment); add generous padding.
    arena_buf := make([]u8, size + 4096)
    defer delete(arena_buf)

    engine_ptr := fixate_initialize(
        &blueprint, nil, nil, &config,
        4096, '\n',
        raw_data(arena_buf), len(arena_buf),
        0, 0, nil, 1024 * 1024,
    )
    context = saved_context
    testing.expect(t, engine_ptr != nil, "Expected non-nil engine handle")
    if engine_ptr == nil do return

    // Configure aggregate: COUNT(*) and SUM(Int field at offset 0 length 5).
    agg_defs := [2]eng.FixateAggDef{
        { op = 0, type_code = u8(bp.FieldType.Int), src_offset = 0, src_length = 5 },  // COUNT(*)
        { op = 1, type_code = u8(bp.FieldType.Int), src_offset = 0, src_length = 5 },  // SUM(int)
    }
    fixate_set_aggregates(engine_ptr, 2, &agg_defs[0])

    // Push compressed data into the ring buffer.
    rb1_addr := fixate_get_raw_buffer_address(engine_ptr)
    rb1_hdr := transmute(^rb.RingBuffer1Header)rb1_addr
    rb1_data_ptr := rawptr(uintptr(rb1_addr) + uintptr(size_of(rb.RingBuffer1Header)))
    mem.copy(rb1_data_ptr, &gzip_data[0], len(gzip_data))
    rb1_hdr.write_ptr = i64(len(gzip_data))

    fixate_notify_pushed(engine_ptr)
    fixate_signal_eof(engine_ptr)

    // Fetch the single partial row.
    out_size: i32
    row_addr := fixate_next_row(engine_ptr, &out_size)
    context = saved_context

    testing.expect(t, row_addr != nil, "Expected partial row address to be non-nil")
    testing.expect(t, out_size > 0, fmt.tprintf("Expected partial row size > 0, got %d", out_size))

    if row_addr != nil && out_size > 0 {
        row_mem := (transmute([^]u8)row_addr)[:out_size]
        // 2 fields: null_bitset = 8 bytes; field slots at [8] (COUNT) and [16] (SUM).
        null_bitset_size := (2 + 63) / 64 * 8
        count_val := (transmute(^i64)&row_mem[null_bitset_size])^
        sum_val   := (transmute(^i64)&row_mem[null_bitset_size + 8])^
        testing.expect(t, count_val == 2,  fmt.tprintf("COUNT(*) = %d, want 2", count_val))
        testing.expect(t, sum_val   == 30, fmt.tprintf("SUM(int) = %d, want 30 (10+20)", sum_val))
    }

    // A second call should return nil / 0 (agg already emitted).
    row_addr2 := fixate_next_row(engine_ptr, &out_size)
    context = saved_context
    testing.expect(t, row_addr2 == nil || out_size == 0,
        "Expected EOF (nil or size 0) on second call after partial row was emitted")

    fixate_destroy(engine_ptr)
    context = saved_context
}
