package fixate

import "core:testing"
import "core:fmt"
import "core:mem"
import "core:time"
import "core:sys/info"
import "core:strconv"
import "core:strings"

import bp "./blueprint"
import rb "./ring_buffer"
import sh "./search"
import dec "./decimal"
import eng "./engine"
import wr "./writer"
import ag "./aggregate"
import dt "./datetime"
import ps "./parser"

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
        // Scalar 2-digit-unroll tail coverage: residual lengths 1..7 (after 0 or 1 SWAR
        // chunks), even and odd, plus non-digits in the first vs second lane of a pair.
        {"12", 12, true},                                     // exactly one pair, no SWAR
        {"123", 123, true},                                   // pair + odd single
        {"123456", 123456, true},                             // three pairs
        {"1234567", 1234567, true},                           // three pairs + odd
        {"1234567890", 1234567890, true},                     // SWAR chunk + one pair tail
        {"12345678901", 12345678901, true},                   // SWAR chunk + pair + odd
        {"123456789012345", 123456789012345, true},           // SWAR + 7 tail (3 pairs + odd)
        {"1a", 0, false},                                     // non-digit in 2nd lane of a pair
        {"a1", 0, false},                                     // non-digit in 1st lane of a pair
        {"12a4", 0, false},                                   // non-digit in 2nd lane, later pair
        {"123a", 0, false},                                   // odd-tail non-digit after a pair
        // Short-int 4-digit SWAR fold coverage (lengths 4..7, the common fixed-width int case),
        // plus a non-digit in each of the four lanes of the 4-digit chunk.
        {"1234", 1234, true},                                 // exactly one 4-digit fold
        {"12345", 12345, true},                               // fold + odd single
        {"123456", 123456, true},                             // fold + one pair
        {"1234567", 1234567, true},                           // fold + pair + odd
        {"0001", 1, true},                                    // fold with leading zeros
        {"9999", 9999, true},                                 // fold max
        {"-1234", -1234, true},                               // sign + fold
        {"a234", 0, false},                                   // non-digit in fold lane 0
        {"1a34", 0, false},                                   // non-digit in fold lane 1
        {"12a4", 0, false},                                   // non-digit in fold lane 2 (also above)
        {"123a", 0, false},                                   // non-digit in fold lane 3 (also above)
        {"1234a", 0, false},                                  // non-digit just after a clean fold
        // 19+-digit overflow tail (parse_long_overflow, the #force_no_inline split path):
        // exact i64 limits, just-over-limit, far-over, and a non-digit inside the slow loop.
        {"9223372036854775806", 9223372036854775806, true},   // i64 max - 1 (19 digits, slow path)
        {"-9223372036854775807", -9223372036854775807, true}, // i64 min + 1
        {"9223372036854775809", 0, false},                    // i64 max + 2 -> overflow
        {"99999999999999999999", 0, false},                   // 20 digits -> overflow
        {"123456789012345678901234567890", 0, false},         // 30 digits -> overflow
        {"123456789012345678a", 0, false},                    // non-digit in the slow guard loop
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
// Test: trim_space_bytes (perf change #2 — trailing-tail SWAR) must produce the
// exact same trimmed subslice as a pure-scalar reference for every field length
// 0..16 with leading/trailing/embedded spaces and tab/CR/LF padding. The native
// path uses an 8-wide all-space SWAR plus a masked trailing-tail SWAR; the scalar
// reference below is the byte-for-byte oracle (4 whitespace classes, both ends).
// ---------------------------------------------------------------------------
@test
test_trim_space_swar_parity :: proc(t: ^testing.T) {
    // Pure-scalar reference: trims the 4 whitespace classes off both ends.
    ref_trim :: proc(s: []u8) -> []u8 {
        is_ws :: proc(b: u8) -> bool { return b == ' ' || b == '\t' || b == '\r' || b == '\n' }
        start := 0
        end := len(s)
        for end > start && is_ws(s[end - 1]) do end -= 1
        for start < end && is_ws(s[start]) do start += 1
        return s[start:end]
    }

    check :: proc(t: ^testing.T, s: []u8) {
        got := wr.trim_space_bytes(s)
        want := ref_trim(s)
        ok := len(got) == len(want)
        if ok {
            for i in 0 ..< len(got) {
                if got[i] != want[i] { ok = false; break }
            }
        }
        testing.expect(t, ok, fmt.tprintf("trim mismatch in=%v got=%v want=%v", s, got, want))
    }

    // Deterministic LCG over a small whitespace/content alphabet across all lengths 0..16,
    // exercising leading/trailing/embedded spaces, tabs, CR, LF, and pure-content fields.
    alphabet := []u8{' ', ' ', ' ', ' ', '\t', '\r', '\n', 'A', '7', 'z', '.', '-'}
    rng: u64 = 0x9E3779B97F4A7C15
    buf: [16]u8
    for length in 0 ..= 16 {
        // 4000 random fields per length give broad coverage of all-space / mixed / non-space tails.
        for _ in 0 ..< 4000 {
            for i in 0 ..< length {
                rng = rng * 6364136223846793005 + 1442695040888963407
                buf[i] = alphabet[(rng >> 33) % u64(len(alphabet))]
            }
            check(t, buf[:length])
        }
    }

    // Explicit boundary fields: all-space of each length, content+space-pad, embedded ws,
    // tab/CR/LF-only padding (must NOT be consumed by the 0x20-only SWAR), mixed tails.
    fixed := [][]u8{
        transmute([]u8)string(""),
        transmute([]u8)string("        "),               // 8 spaces (one full SWAR chunk)
        transmute([]u8)string("                "),       // 16 spaces (two chunks)
        transmute([]u8)string("A       "),               // content + 7-space tail
        transmute([]u8)string("       A"),               // 7-space lead + content (leading masked-tail SWAR)
        transmute([]u8)string("        A"),              // 8-space lead chunk + content
        transmute([]u8)string("         123"),           // 9-space lead (full chunk + masked tail)
        transmute([]u8)string("                123.45"), // 16-space lead (two full chunks) + content
        transmute([]u8)string("        \t  42"),          // 8-space chunk then tab then spaces + content
        transmute([]u8)string("A              X"),        // content both ends, embedded spaces
        transmute([]u8)string("123.45    "),
        transmute([]u8)string("\t\t\t\t\t\t\t\t"),         // all tabs (non-0x20 padding)
        transmute([]u8)string("ab\t  "),                  // content, tab, then spaces
        transmute([]u8)string("  \tab"),                   // leading spaces then tab
        transmute([]u8)string("ab\r\n"),                   // CRLF trailing
        transmute([]u8)string("ab  \t\r\n  "),             // mixed trailing whitespace
        transmute([]u8)string("   ab   cd   "),            // embedded spaces preserved
        transmute([]u8)string("x"),
        transmute([]u8)string(" x "),
    }
    for f in fixed do check(t, f)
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
        // Signed-zero parity (BUG-007): pre-negation must keep -0.0 bit-identical to strconv.
        "-0", "-0.0", "-0.00", "+0", "-0.000000",
        // Fast-path envelope edges + fallback cases (>15 digits, exponent, huge scale):
        "1.5e3", "1E10", "1000000000000000.5", "1234567890123456789", "0.00000000000000000001",
        // Multi-digit mantissa SWAR fold coverage (4..18 digits, integer + fractional, signed,
        // leading zeros, signed-zero). These exercise the 8-wide pre-dot and post-dot folds plus
        // the scalar tail; every case must stay bit-identical to strconv (Clinger envelope or the
        // >15-digit / out-of-envelope fallback).
        "1234", "12345", "123456", "1234567", "12345678", "123456789", "1234567890",
        "12345678901", "123456789012", "1234567890123", "12345678901234", "123456789012345",
        "1234567890123456", "12345678901234567", "123456789012345678",                 // 4..18 integer digits
        "-1234", "-12345678", "-123456789012345", "-123456789012345678",               // negative
        "0.1234", "0.12345678", "0.123456789012345", "12345.678", "12345678.9012345",  // fractional folds
        "1234.56789012", "12345678.90123456", "1234567.8", "-1234.56789012",            // mixed int.frac
        "00001234", "0000.0001", "00012345678.000123", "00000000000000000001",         // leading zeros
        "-0.00000000", "0.00000000", "-00000.0000", "+12345678.9012345",                // signed/zero runs
        "12345678.000000000", "100000000.00000001", "999999999999999.0",                // boundary widths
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
    
    when ODIN_ARCH == .amd64 do testing.expect(t, sh.char_search_avx2(raw_data(buf), 'd', 100) == 45, "AVX2: Expected 45")
    testing.expect(t, sh.char_search_simd128(raw_data(buf), 'd', 100) == 45, "SIMD128: Expected 45")
    testing.expect(t, sh.char_search_scalar(raw_data(buf), 'd', 100) == 45, "Scalar: Expected 45")

    when ODIN_ARCH == .amd64 do testing.expect(t, sh.char_search_avx2(raw_data(buf), 'z', 100) == -1, "AVX2: Expected -1")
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

// decimal_reference_unscaled is a pure per-digit (no SWAR) reference parser used only by the
// SWAR-parity test. It mirrors parse_decimal_fast's semantics for valid inputs: optional
// sign, an integer run, optional dot + fractional run, target scale padding, and HALF_UP /
// HALF_EVEN / DOWN rounding of the first discarded fractional digit. Returns ok=false on
// anything malformed (the parity test only feeds it well-formed strings).
decimal_reference_unscaled :: proc(s: string, scale: int, rmode: int) -> (val: i128, ok: bool) {
    b := transmute([]u8)s
    i := 0
    neg := false
    if i < len(b) && (b[i] == '+' || b[i] == '-') {
        neg = b[i] == '-'
        i += 1
    }
    accum: i128 = 0
    decimals := 0
    dot := false
    discarded := -1
    any_after := false
    saw_digit := false
    for i < len(b) {
        c := b[i]
        if c == '.' {
            if dot do return 0, false
            dot = true
        } else if c >= '0' && c <= '9' {
            saw_digit = true
            d := int(c - '0')
            if !dot {
                accum = accum * 10 + i128(d)
            } else {
                decimals += 1
                if decimals <= scale {
                    accum = accum * 10 + i128(d)
                } else if decimals == scale + 1 {
                    discarded = d
                } else if d != 0 {
                    any_after = true
                }
            }
        } else {
            return 0, false
        }
        i += 1
    }
    if !saw_digit do return 0, false
    for decimals < scale {
        accum *= 10
        decimals += 1
    }
    round_up := false
    if discarded != -1 {
        switch rmode {
        case 0: round_up = discarded >= 5
        case 1:
            if discarded > 5 {
                round_up = true
            } else if discarded == 5 {
                round_up = any_after || (accum % 2 != 0)
            }
        case 2: round_up = false
        }
    }
    if round_up do accum += 1
    return neg ? -accum : accum, true
}

// test_decimal_swar_parity sweeps decimal strings with long integer-part runs (the region
// the 8-digit SWAR fold covers) across scales and rounding modes, asserting parse_decimal_fast
// (SWAR enabled) matches the pure per-digit reference. Guards the SWAR-vs-scalar boundary.
@test
test_decimal_swar_parity :: proc(t: ^testing.T) {
    cases := []string{
        // <8, ==8, >8, up to 18 integer digits; leading zeros; with fractional tails.
        "0", "5", "00", "07", "12345678", "00012345", "000000001",
        "1234567890", "123456789012345678", "999999999999999999",
        "100000000000000000", "000000000000000007",
        "12345.67", "00001234.5", "123456789.987654321",
        "12345678901234.5678", "0.5", "0.05", "0.15", "0.25", "0.45",
        "100000000.000000005", "999999999.999999995",
        "1234567812345678", "10000000.5", "99999999.99",
        // Short Decimal(p<=15) cases exercising the 4-digit integer + fractional SWAR folds:
        // integer parts of 1..7 digits (never reach the 8-wide loop) and within-scale
        // fractional runs of >=4 digits (folded as a 32-bit chunk), incl. boundary rounding.
        "1234", "12345", "123456", "1234567", "0001", "9999",
        "1234.5678", "123.4567", "12.3456", "1.2345", "1234.0000",
        "0.1234", "0.0001", "11.1100", "1234.56785", "1234.56784",  // frac + discard boundary
        "0.123456", "12.345678", "123456.789012", "999999.999999",   // scale-6 within-scale runs
        "1000.0001", "9999.9999", "5.5555", "12345.6789",
    }
    scales := []int{0, 2, 4, 6, 8}
    rmodes := []int{0, 1, 2}
    for c in cases {
        for scale in scales {
            for rmode in rmodes {
                ref, ref_ok := decimal_reference_unscaled(c, scale, rmode)
                // Use a generous precision so the limit check never trips; precision<=18
                // forces the i64 SWAR path.
                got, got_ok := dec.parse_decimal_fast(transmute([]u8)string(c), 18, scale, rmode)
                if !ref_ok do continue
                // Reference may exceed i64 precision for some long inputs at high scale;
                // only compare when both succeed (precision limit is tested elsewhere).
                if !got_ok do continue
                testing.expect(t, i128(got) == ref,
                    fmt.tprintf("SWAR parity mismatch for %q scale=%d rmode=%d: got %d, ref %d",
                        c, scale, rmode, got, ref))
            }
        }
    }

    // i128 (precision>18) SWAR parity: long integer-part runs (19..38 digits) exercise the
    // new i128 8-digit SWAR fold. precision=38 keeps the limit generous so the fold's value
    // is compared directly against the per-digit i128 reference across scales/rounding.
    i128_cases := []string{
        "1234567890123456789",                    // 19 integer digits
        "12345678901234567890",                   // 20
        "99999999999999999999",                   // 20, all nines
        "123456789012345678901234567890",         // 30
        "00000000001234567890123456789",          // leading zeros then 19 sig
        "12345678901234567890.123",               // i128 int part + frac
        "9999999999999999999999.5",               // round boundary
        "100000000000000000000.000000005",
        "12345678901234567890123456789012345",    // 35 integer digits
        "1234567812345678123456781234567812",      // 34, multiple full SWAR chunks
    }
    for c in i128_cases {
        for scale in scales {
            for rmode in rmodes {
                ref, ref_ok := decimal_reference_unscaled(c, scale, rmode)
                got, got_ok := dec.parse_decimal_fast(transmute([]u8)string(c), 38, scale, rmode)
                if !ref_ok do continue
                if !got_ok do continue
                testing.expect(t, i128(got) == ref,
                    fmt.tprintf("i128 SWAR parity mismatch for %q scale=%d rmode=%d: got %d, ref %d",
                        c, scale, rmode, got, ref))
            }
        }
    }

    // i128 fractional-fold parity, targeting the new i128 within-scale 4-wide fractional fold
    // and the divide-free scalar tail (the Decimal(28,6) / Decimal(20,4) path). These are the
    // cases the prior sweep did NOT cover: SMALL decimals (so the fold only touches fractional
    // digits), POSITIVE and NEGATIVE, with within-scale fractional runs of length 1..8, values
    // unscaled ±1, leading zeros, and values crossing the scale boundary (rounding/discard).
    // Each (string, precision, scale) triple is parsed via the i128 path (precision >= 19) and
    // compared against the pure per-digit scalar reference. The negative cases prove no sign is
    // lost on the fast path (e.g. "-0.0001" at scale 4 must round-trip to unscaled -1, NOT 0).
    Frac128 :: struct { s: string, prec: int, scale: int }
    frac128_cases := []Frac128{
        // Decimal(20,4): small negatives, within-scale runs 1..4, unscaled +-1, leading zeros.
        {"0.0001", 20, 4}, {"-0.0001", 20, 4},          // unscaled +-1 (the disputed round-trip)
        {"0.0010", 20, 4}, {"-0.0010", 20, 4},
        {"0.1234", 20, 4}, {"-0.1234", 20, 4},
        {"1.2345", 20, 4}, {"-1.2345", 20, 4},          // crosses scale boundary (discard digit)
        {"0.5000", 20, 4}, {"-0.5000", 20, 4},
        {"00.0001", 20, 4}, {"-00.0001", 20, 4},        // leading zeros in integer part
        {"123.4567", 20, 4}, {"-123.4567", 20, 4},
        {"9999.9999", 20, 4}, {"-9999.9999", 20, 4},
        // Decimal(28,6): small negatives, within-scale runs 1..8, unscaled +-1, leading zeros.
        {"0.000001", 28, 6}, {"-0.000001", 28, 6},      // unscaled +-1 at scale 6
        {"0.000010", 28, 6}, {"-0.000010", 28, 6},
        {"0.123456", 28, 6}, {"-0.123456", 28, 6},      // full 6-digit fractional run (4-fold + tail)
        {"0.100000", 28, 6}, {"-0.100000", 28, 6},
        {"0.0001", 28, 6}, {"-0.0001", 28, 6},          // run shorter than scale (padding)
        {"1.5", 28, 6}, {"-1.5", 28, 6},
        {"12.345678", 28, 6}, {"-12.345678", 28, 6},    // crosses scale boundary (discard + round)
        {"000.000001", 28, 6}, {"-000.000001", 28, 6},  // leading zeros
        {"123456.789012", 28, 6}, {"-123456.789012", 28, 6},
        // Longer fractional runs (5..8 digits) crossing the scale boundary, both signs.
        {"0.12345", 28, 6}, {"-0.12345", 28, 6},
        {"0.1234567", 28, 6}, {"-0.1234567", 28, 6},
        {"0.12345678", 28, 6}, {"-0.12345678", 28, 6},
        {"7.0000005", 28, 6}, {"-7.0000005", 28, 6},    // round-half boundary at the discard
        // Near the i128 overflow cap: large integer part + fractional run (38 sig digits).
        {"1234567890123456789012345678901.234567", 38, 6},
        {"-1234567890123456789012345678901.234567", 38, 6},
        {"99999999999999999999999999999999.99999", 38, 5},
        {"-99999999999999999999999999999999.99999", 38, 5},
    }
    for fc in frac128_cases {
        for rmode in rmodes {
            ref, ref_ok := decimal_reference_unscaled(fc.s, fc.scale, rmode)
            got, got_ok := dec.parse_decimal_fast(transmute([]u8)string(fc.s), fc.prec, fc.scale, rmode)
            // Both must agree on success/failure AND on value. If the fast path ever diverged
            // (e.g. dropped the sign), this catches it; the fast path must fall back to scalar,
            // never produce a wrong value.
            testing.expect(t, ref_ok == got_ok,
                fmt.tprintf("i128 frac parity ok-mismatch for %q prec=%d scale=%d rmode=%d: got_ok %v, ref_ok %v",
                    fc.s, fc.prec, fc.scale, rmode, got_ok, ref_ok))
            if ref_ok && got_ok {
                testing.expect(t, i128(got) == ref,
                    fmt.tprintf("i128 frac parity mismatch for %q prec=%d scale=%d rmode=%d: got %d, ref %d",
                        fc.s, fc.prec, fc.scale, rmode, got, ref))
            }
        }
    }

    // Explicit assertion of the disputed claim: "-0.0001" at Decimal(20,4) is unscaled -1,
    // and "-0.000001" at Decimal(28,6) is unscaled -1 — NOT 0 (no sign loss on the fast path).
    {
        v1, ok1 := dec.parse_decimal_fast(transmute([]u8)string("-0.0001"), 20, 4, 0)
        testing.expect(t, ok1 && v1 == -1,
            fmt.tprintf(`"-0.0001" Decimal(20,4): expected unscaled -1, got %d (ok=%v)`, v1, ok1))
        v2, ok2 := dec.parse_decimal_fast(transmute([]u8)string("-0.000001"), 28, 6, 0)
        testing.expect(t, ok2 && v2 == -1,
            fmt.tprintf(`"-0.000001" Decimal(28,6): expected unscaled -1, got %d (ok=%v)`, v2, ok2))
        p1, okp1 := dec.parse_decimal_fast(transmute([]u8)string("0.0001"), 20, 4, 0)
        testing.expect(t, okp1 && p1 == 1,
            fmt.tprintf(`"0.0001" Decimal(20,4): expected unscaled 1, got %d (ok=%v)`, p1, okp1))
    }

    // ---- decimal_apply_padding parity --------------------------------------------------
    // Values whose source has FEWER fractional digits than the target scale must be
    // zero-padded by decimal_apply_padding (now a single 10^pad multiply + one overflow
    // pre-check). Sweep inputs needing 1..N pad steps across the i64 path (precision<=18) and
    // the i128 path (precision>18), positive and negative, AND values at/near the unscaled
    // overflow boundary where padding must REJECT (ref and got must agree on ok and value).
    Pad :: struct { s: string, prec: int, scale: int }
    pad_cases := []Pad{
        // i64 path: integer-only and short-fraction inputs padded up to the target scale.
        {"5", 18, 6}, {"-5", 18, 6}, {"123", 18, 4}, {"-123", 18, 4},
        {"0", 18, 6}, {"-0", 18, 6}, {"1.2", 18, 8}, {"-1.2", 18, 8},
        {"12.34", 18, 6}, {"-12.34", 18, 6}, {"0.5", 18, 6}, {"100", 18, 2},
        {"123456789012", 18, 6}, {"-123456789012", 18, 6},   // pad pushes toward i64 width
        // i64 padding overflow boundary: 10^12 unscaled, padded by 6 -> 10^18 which is < MAX_I64
        // but >= 10^precision(18) so the limit check rejects; padded by 7 would overflow.
        {"1000000000000", 18, 6}, {"999999999999", 18, 6},
        {"1", 18, 18}, {"9", 18, 18},                         // max pad on the i64 path
        // i128 path: integer-only and short-fraction inputs padded up to large scales.
        {"5", 28, 6}, {"-5", 28, 6}, {"123456789012345", 28, 6}, {"-123456789012345", 28, 6},
        {"1.2", 28, 8}, {"-1.2", 28, 8}, {"12345678901234567890", 28, 4},
        {"-12345678901234567890", 28, 4}, {"0", 28, 6}, {"-0", 28, 6},
        {"1", 38, 38}, {"-1", 38, 38},                        // max pad on the i128 path
        // i128 padding near the unscaled overflow boundary (10^38 < MAX_I128): a value that
        // pads to exactly the precision limit vs one that overflows the precision/limit check.
        {"99999999999999999999999999999999", 38, 5},
        {"-99999999999999999999999999999999", 38, 5},
        {"100000000000000000000000000000000", 38, 6},        // pads past 10^38 region -> reject
    }
    for pc in pad_cases {
        for rmode in rmodes {
            // The reference parser models digit/dot/round but NOT the precision-limit / overflow
            // reject, so compare values only when BOTH succeed (as the integer sweep does); the
            // dedicated reject assertions below cover the padding-overflow boundary explicitly.
            ref, ref_ok := decimal_reference_unscaled(pc.s, pc.scale, rmode)
            got, got_ok := dec.parse_decimal_fast(transmute([]u8)string(pc.s), pc.prec, pc.scale, rmode)
            if !ref_ok || !got_ok do continue
            testing.expect(t, i128(got) == ref,
                fmt.tprintf("pad parity mismatch for %q prec=%d scale=%d rmode=%d: got %d, ref %d",
                    pc.s, pc.prec, pc.scale, rmode, got, ref))
        }
    }

    // Explicit padding outcomes at/near the boundary (the single-multiply pre-check must
    // accept what the per-step loop accepted and reject what it rejected, byte-identically).
    {
        // i64 path: "5" at Decimal(18,6) pads to unscaled 5_000_000 (well within 10^18).
        v, ok := dec.parse_decimal_fast(transmute([]u8)string("5"), 18, 6, 0)
        testing.expect(t, ok && v == 5_000_000,
            fmt.tprintf(`"5" Decimal(18,6): expected 5000000, got %d (ok=%v)`, v, ok))
        // i64 path: "-1.2" at Decimal(18,8) -> -120000000.
        v2, ok2 := dec.parse_decimal_fast(transmute([]u8)string("-1.2"), 18, 8, 0)
        testing.expect(t, ok2 && v2 == -120_000_000,
            fmt.tprintf(`"-1.2" Decimal(18,8): expected -120000000, got %d (ok=%v)`, v2, ok2))
        // i64 padding overflow: "1000000000000" (10^12) padded by 6 -> 10^18, which is < MAX_I64
        // but >= 10^18 (the precision-18 limit) so the parse is rejected — same as the loop.
        _, ok3 := dec.parse_decimal_fast(transmute([]u8)string("1000000000000"), 18, 6, 0)
        testing.expect(t, !ok3, `"1000000000000" Decimal(18,6): expected reject (pads to >=10^18)`)
        // i128 path: "123456789012345" at Decimal(28,6) -> *10^6, large but in-range.
        v4, ok4 := dec.parse_decimal_fast(transmute([]u8)string("123456789012345"), 28, 6, 0)
        testing.expect(t, ok4 && v4 == 123456789012345_000000,
            fmt.tprintf(`"123456789012345" Decimal(28,6): expected 123456789012345000000, got %d (ok=%v)`, v4, ok4))
        // i128 padding overflow: a 33-digit integer padded by 6 exceeds 10^38 and is rejected.
        _, ok5 := dec.parse_decimal_fast(transmute([]u8)string("100000000000000000000000000000000"), 38, 6, 0)
        testing.expect(t, !ok5, `33-digit value Decimal(38,6): expected reject (pads past 10^38)`)
    }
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
// M5: SUM(decimal) i128 overflow → the aggregate emits NULL (Spark returns NULL
// on decimal SUM overflow rather than wrapping the accumulator silently).
// ---------------------------------------------------------------------------
@test
test_agg_sum_decimal_overflow :: proc(t: ^testing.T) {
    // precision=38, scale=0: each "999…9" (38 nines) ≈ 9.99e37 unscaled.
    // i128 max ≈ 1.70e38; summing two such values (≈2.00e38) overflows i128.
    // Output precision = 38+10 capped at 38 (>18 → large emit path).
    nines38 := "99999999999999999999999999999999999999" // 38 digits
    defs := []eng.FixateAggDef{
        { op = 1, type_code = u8(bp.FieldType.Decimal), precision = 38, scale = 0,
          src_offset = 0, src_length = u32(len(nines38)) },
    }
    engine_inst, arena_buf := make_agg_engine(defs)
    defer delete(arena_buf)

    ag.agg_update_record(engine_inst, transmute([]u8)string(nines38))
    ag.agg_update_record(engine_inst, transmute([]u8)string(nines38))
    ag.agg_update_record(engine_inst, transmute([]u8)string(nines38))

    testing.expect(t, engine_inst.agg_states[0].seen, "seen should be true (non-null values folded)")
    testing.expect(t, engine_inst.agg_states[0].overflowed,
        "i128 SUM should be flagged overflowed after summing 38-nine values")

    // Emit: the single decimal SUM field must be NULL (bit 0 of the null bitset set).
    ag.agg_emit_partial(engine_inst)
    row := engine_inst.row_buffer
    null_word := (transmute(^u64)&row[0])^
    testing.expect(t, (null_word >> 0) & 1 == 1,
        "SUM(decimal) field should be NULL when the i128 accumulator overflowed")
}

// M5 (negative-direction): overflow on the negative side is also detected.
@test
test_agg_sum_decimal_overflow_negative :: proc(t: ^testing.T) {
    neg_nines38 := "-99999999999999999999999999999999999999" // 38 digits, negative
    defs := []eng.FixateAggDef{
        { op = 1, type_code = u8(bp.FieldType.Decimal), precision = 38, scale = 0,
          src_offset = 0, src_length = u32(len(neg_nines38)) },
    }
    engine_inst, arena_buf := make_agg_engine(defs)
    defer delete(arena_buf)

    ag.agg_update_record(engine_inst, transmute([]u8)string(neg_nines38))
    ag.agg_update_record(engine_inst, transmute([]u8)string(neg_nines38))
    ag.agg_update_record(engine_inst, transmute([]u8)string(neg_nines38))

    testing.expect(t, engine_inst.agg_states[0].overflowed,
        "negative i128 SUM should be flagged overflowed")

    ag.agg_emit_partial(engine_inst)
    row := engine_inst.row_buffer
    null_word := (transmute(^u64)&row[0])^
    testing.expect(t, (null_word >> 0) & 1 == 1,
        "SUM(decimal) field should be NULL on negative i128 overflow")
}

// M5 (no false positive): a SUM that does NOT overflow must still emit its value.
@test
test_agg_sum_decimal_no_overflow :: proc(t: ^testing.T) {
    // precision=20 (>18, large emit path), scale=0, modest values → no overflow.
    defs := []eng.FixateAggDef{
        { op = 1, type_code = u8(bp.FieldType.Decimal), precision = 20, scale = 0,
          src_offset = 0, src_length = 5 },
    }
    engine_inst, arena_buf := make_agg_engine(defs)
    defer delete(arena_buf)

    ag.agg_update_record(engine_inst, transmute([]u8)string("  100"))
    ag.agg_update_record(engine_inst, transmute([]u8)string("  200"))
    ag.agg_update_record(engine_inst, transmute([]u8)string("  300"))

    testing.expect(t, !engine_inst.agg_states[0].overflowed, "no overflow expected for modest sum")
    testing.expect(t, engine_inst.agg_states[0].acc_i128 == 600,
        fmt.tprintf("SUM(decimal) acc expected 600, got %d", engine_inst.agg_states[0].acc_i128))

    ag.agg_emit_partial(engine_inst)
    row := engine_inst.row_buffer
    null_word := (transmute(^u64)&row[0])^
    testing.expect(t, (null_word >> 0) & 1 == 0, "non-overflowing SUM(decimal) should NOT be null")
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

// ---------------------------------------------------------------------------
// TEST-001: decimal rounding modes — HALF_EVEN tie-break (round to even) and
// DOWN truncation. Rounding-mode codes: 0=HALF_UP, 1=HALF_EVEN, 2=DOWN.
// ---------------------------------------------------------------------------
@test
test_decimal_rounding_modes :: proc(t: ^testing.T) {
    // HALF_EVEN: "1.225" -> scale 2 discards a '5' with nothing after; the kept
    // last digit is '2' (even), so it stays -> 1.22 (unscaled 122).
    val, ok := dec.parse_decimal_fast(transmute([]u8)string("1.225"), 5, 2, 1)
    testing.expect(t, ok, "HALF_EVEN parse of 1.225 should succeed")
    testing.expect(t, val == 122, fmt.tprintf("HALF_EVEN 1.225 -> expected 122, got %d", val))

    // HALF_EVEN: "1.235" discards '5'; kept last digit '3' (odd) rounds up -> 1.24 (124).
    val, ok = dec.parse_decimal_fast(transmute([]u8)string("1.235"), 5, 2, 1)
    testing.expect(t, ok, "HALF_EVEN parse of 1.235 should succeed")
    testing.expect(t, val == 124, fmt.tprintf("HALF_EVEN 1.235 -> expected 124, got %d", val))

    // HALF_EVEN with a non-zero digit after the tie digit forces a round-up
    // regardless of even/odd: "1.2251" -> discarded '5', any_non_zero_after -> 1.23.
    val, ok = dec.parse_decimal_fast(transmute([]u8)string("1.2251"), 5, 2, 1)
    testing.expect(t, ok, "HALF_EVEN parse of 1.2251 should succeed")
    testing.expect(t, val == 123, fmt.tprintf("HALF_EVEN 1.2251 -> expected 123, got %d", val))

    // DOWN: always truncates toward zero, never rounds up.
    val, ok = dec.parse_decimal_fast(transmute([]u8)string("1.239"), 5, 2, 2)
    testing.expect(t, ok, "DOWN parse of 1.239 should succeed")
    testing.expect(t, val == 123, fmt.tprintf("DOWN 1.239 -> expected 123, got %d", val))

    val, ok = dec.parse_decimal_fast(transmute([]u8)string("-1.239"), 5, 2, 2)
    testing.expect(t, ok, "DOWN parse of -1.239 should succeed")
    testing.expect(t, val == -123, fmt.tprintf("DOWN -1.239 -> expected -123, got %d", val))
}

// ---------------------------------------------------------------------------
// TEST-002: precision / accumulator overflow rejection. A value exceeding the
// declared precision returns ok=false on both the i64 fast path and the i128 path,
// and a 39-digit input on the i128 path (overflows the accumulator) is rejected.
// ---------------------------------------------------------------------------
@test
test_decimal_precision_overflow :: proc(t: ^testing.T) {
    // i64 fast path (precision <= 18): "1000" has 4 significant digits, but the
    // unscaled value 1000 >= 10^3, so precision 3 must reject it.
    _, ok := dec.parse_decimal_fast(transmute([]u8)string("1000"), 3, 0, 0)
    testing.expect(t, !ok, "precision-3 should reject unscaled 1000 (i64 path)")

    // A value that fits exactly at precision 4 should still pass (boundary sanity).
    val, ok2 := dec.parse_decimal_fast(transmute([]u8)string("9999"), 4, 0, 0)
    testing.expect(t, ok2 && val == 9999, fmt.tprintf("precision-4 9999 should pass, got ok=%v val=%d", ok2, val))

    // i128 path (precision >= 19): 20-digit value exceeds precision 19.
    _, ok3 := dec.parse_decimal_fast(transmute([]u8)string("99999999999999999999"), 19, 0, 0)
    testing.expect(t, !ok3, "precision-19 should reject a 20-digit unscaled value (i128 path)")

    // 39-digit input on the i128 path: i128 max is ~1.7e38 (38 digits), so a 39-digit
    // integer overflows the accumulator and must be rejected during accumulation.
    _, ok4 := dec.parse_decimal_fast(transmute([]u8)string("999999999999999999999999999999999999999"), 38, 0, 0)
    testing.expect(t, !ok4, "39-digit input should be rejected (i128 accumulator overflow)")
}

// ---------------------------------------------------------------------------
// TEST-003: aggregate Float/Double SUM/MIN/MAX via agg_update_record /
// agg_emit_partial (the acc_f64 path).
// ---------------------------------------------------------------------------
@test
test_agg_float_double :: proc(t: ^testing.T) {
    // Double: SUM, MIN, MAX over the same column.
    defs := []eng.FixateAggDef{
        { op = 1, type_code = u8(bp.FieldType.Double), src_offset = 0, src_length = 6 }, // SUM
        { op = 2, type_code = u8(bp.FieldType.Double), src_offset = 0, src_length = 6 }, // MIN
        { op = 3, type_code = u8(bp.FieldType.Double), src_offset = 0, src_length = 6 }, // MAX
    }
    engine_inst, arena_buf := make_agg_engine(defs)
    defer delete(arena_buf)

    ag.agg_update_record(engine_inst, transmute([]u8)string(" 1.500"))
    ag.agg_update_record(engine_inst, transmute([]u8)string("-2.250"))
    ag.agg_update_record(engine_inst, transmute([]u8)string(" 4.000"))

    // SUM = 1.5 - 2.25 + 4.0 = 3.25
    testing.expect(t, engine_inst.agg_states[0].acc_f64 == 3.25,
        fmt.tprintf("SUM(double) acc: expected 3.25, got %v", engine_inst.agg_states[0].acc_f64))
    testing.expect(t, engine_inst.agg_states[1].acc_f64 == -2.25,
        fmt.tprintf("MIN(double) acc: expected -2.25, got %v", engine_inst.agg_states[1].acc_f64))
    testing.expect(t, engine_inst.agg_states[2].acc_f64 == 4.0,
        fmt.tprintf("MAX(double) acc: expected 4.0, got %v", engine_inst.agg_states[2].acc_f64))

    ag.agg_emit_partial(engine_inst)
    row := engine_inst.row_buffer
    null_bitset_size := (3 + 63) / 64 * 8 // 8
    sum_slot := (transmute(^f64)&row[null_bitset_size])^
    min_slot := (transmute(^f64)&row[null_bitset_size + 8])^
    max_slot := (transmute(^f64)&row[null_bitset_size + 16])^
    testing.expect(t, sum_slot == 3.25, fmt.tprintf("emitted SUM(double) = %v, want 3.25", sum_slot))
    testing.expect(t, min_slot == -2.25, fmt.tprintf("emitted MIN(double) = %v, want -2.25", min_slot))
    testing.expect(t, max_slot == 4.0, fmt.tprintf("emitted MAX(double) = %v, want 4.0", max_slot))

    // Float: MIN/MAX emit f32 bits in the low 32 bits of the slot.
    fdefs := []eng.FixateAggDef{
        { op = 2, type_code = u8(bp.FieldType.Float), src_offset = 0, src_length = 6 }, // MIN
        { op = 3, type_code = u8(bp.FieldType.Float), src_offset = 0, src_length = 6 }, // MAX
    }
    feng, farena := make_agg_engine(fdefs)
    defer delete(farena)

    ag.agg_update_record(feng, transmute([]u8)string(" 2.500"))
    ag.agg_update_record(feng, transmute([]u8)string(" 0.500"))
    ag.agg_update_record(feng, transmute([]u8)string(" 9.000"))

    ag.agg_emit_partial(feng)
    frow := feng.row_buffer
    fnull := (2 + 63) / 64 * 8 // 8
    fmin := (transmute(^u32)&frow[fnull])^
    fmax := (transmute(^u32)&frow[fnull + 8])^
    testing.expect(t, transmute(f32)fmin == f32(0.5), fmt.tprintf("emitted MIN(float) = %v, want 0.5", transmute(f32)fmin))
    testing.expect(t, transmute(f32)fmax == f32(9.0), fmt.tprintf("emitted MAX(float) = %v, want 9.0", transmute(f32)fmax))
}

// ---------------------------------------------------------------------------
// TEST-006: null-bitset write-exactly-once regression. Build a fixed-width row
// across many columns with alternating null / non-null fields and assert each
// null bit is exactly correct — a field is never both value-written and null-marked.
// ---------------------------------------------------------------------------
@test
test_null_bitset_write_once :: proc(t: ^testing.T) {
    N :: 130 // > 128 to span three null-bitset words (64 bits each)
    null_bitset_size := int((N + 63) / 64) * 8 // 24 bytes
    buf := make([]u8, null_bitset_size + N * 8 + 64)
    defer delete(buf)
    // Pre-fill the bitset region with 1s to prove row_writer_init zeros it and
    // typed writers leave the bit clear (do not re-set it).
    for i in 0..<null_bitset_size do buf[i] = 0xFF

    w: wr.UnsafeRowWriter
    wr.row_writer_init(&w, buf, u32(N))

    // Even fields: non-null int = field index. Odd fields: explicit null.
    for i in 0..<N {
        if i % 2 == 0 {
            wr.row_writer_write_int(&w, u32(i), i32(i))
        } else {
            wr.row_writer_write_null(&w, u32(i))
        }
    }

    for i in 0..<N {
        word := (transmute(^u64)&buf[(i / 64) * 8])^
        bit := (word >> uint(i % 64)) & 1
        if i % 2 == 0 {
            testing.expect(t, bit == 0, fmt.tprintf("field %d should NOT be null (bit set)", i))
            slot := (transmute(^i64)&buf[null_bitset_size + i * 8])^
            testing.expect(t, slot == i64(i), fmt.tprintf("field %d value = %d, want %d", i, slot, i))
        } else {
            testing.expect(t, bit == 1, fmt.tprintf("field %d should be null (bit clear)", i))
        }
    }
}

// ---------------------------------------------------------------------------
// TEST-008: aggregate SUM/MIN/MAX over Byte/Short/Long; COUNT(col) over a String
// column (counts non-null); zero-as-null interaction with MIN.
// ---------------------------------------------------------------------------
@test
test_agg_int_widths_and_string_count :: proc(t: ^testing.T) {
    // Byte SUM/MIN/MAX.
    bdefs := []eng.FixateAggDef{
        { op = 1, type_code = u8(bp.FieldType.Byte), src_offset = 0, src_length = 4 }, // SUM
        { op = 2, type_code = u8(bp.FieldType.Byte), src_offset = 0, src_length = 4 }, // MIN
        { op = 3, type_code = u8(bp.FieldType.Byte), src_offset = 0, src_length = 4 }, // MAX
    }
    beng, barena := make_agg_engine(bdefs)
    defer delete(barena)
    ag.agg_update_record(beng, transmute([]u8)string("  10"))
    ag.agg_update_record(beng, transmute([]u8)string(" -20"))
    ag.agg_update_record(beng, transmute([]u8)string("  30"))
    testing.expect(t, beng.agg_states[0].acc_i64 == 20, fmt.tprintf("SUM(byte) expected 20, got %d", beng.agg_states[0].acc_i64))
    testing.expect(t, beng.agg_states[1].acc_i64 == -20, fmt.tprintf("MIN(byte) expected -20, got %d", beng.agg_states[1].acc_i64))
    testing.expect(t, beng.agg_states[2].acc_i64 == 30, fmt.tprintf("MAX(byte) expected 30, got %d", beng.agg_states[2].acc_i64))

    // Short SUM/MIN/MAX.
    sdefs := []eng.FixateAggDef{
        { op = 1, type_code = u8(bp.FieldType.Short), src_offset = 0, src_length = 6 },
        { op = 2, type_code = u8(bp.FieldType.Short), src_offset = 0, src_length = 6 },
        { op = 3, type_code = u8(bp.FieldType.Short), src_offset = 0, src_length = 6 },
    }
    seng, sarena := make_agg_engine(sdefs)
    defer delete(sarena)
    ag.agg_update_record(seng, transmute([]u8)string("   100"))
    ag.agg_update_record(seng, transmute([]u8)string("  -300"))
    ag.agg_update_record(seng, transmute([]u8)string("   200"))
    testing.expect(t, seng.agg_states[0].acc_i64 == 0, fmt.tprintf("SUM(short) expected 0, got %d", seng.agg_states[0].acc_i64))
    testing.expect(t, seng.agg_states[1].acc_i64 == -300, fmt.tprintf("MIN(short) expected -300, got %d", seng.agg_states[1].acc_i64))
    testing.expect(t, seng.agg_states[2].acc_i64 == 200, fmt.tprintf("MAX(short) expected 200, got %d", seng.agg_states[2].acc_i64))

    // Long SUM/MIN/MAX.
    ldefs := []eng.FixateAggDef{
        { op = 1, type_code = u8(bp.FieldType.Long), src_offset = 0, src_length = 12 },
        { op = 2, type_code = u8(bp.FieldType.Long), src_offset = 0, src_length = 12 },
        { op = 3, type_code = u8(bp.FieldType.Long), src_offset = 0, src_length = 12 },
    }
    leng, larena := make_agg_engine(ldefs)
    defer delete(larena)
    ag.agg_update_record(leng, transmute([]u8)string("  1000000000"))
    ag.agg_update_record(leng, transmute([]u8)string("  3000000000"))
    ag.agg_update_record(leng, transmute([]u8)string("  2000000000"))
    testing.expect(t, leng.agg_states[0].acc_i64 == 6000000000, fmt.tprintf("SUM(long) expected 6000000000, got %d", leng.agg_states[0].acc_i64))
    testing.expect(t, leng.agg_states[1].acc_i64 == 1000000000, fmt.tprintf("MIN(long) expected 1000000000, got %d", leng.agg_states[1].acc_i64))
    testing.expect(t, leng.agg_states[2].acc_i64 == 3000000000, fmt.tprintf("MAX(long) expected 3000000000, got %d", leng.agg_states[2].acc_i64))

    // COUNT(col) over a String column: counts every non-null value.
    cdefs := []eng.FixateAggDef{
        { op = 4, type_code = u8(bp.FieldType.String), src_offset = 0, src_length = 5 },
    }
    ceng, carena := make_agg_engine(cdefs)
    defer delete(carena)
    ag.agg_update_record(ceng, transmute([]u8)string("apple"))
    ag.agg_update_record(ceng, transmute([]u8)string("     "))  // blank -> null, not counted
    ag.agg_update_record(ceng, transmute([]u8)string("pear "))
    testing.expect(t, ceng.agg_states[0].acc_i64 == 2,
        fmt.tprintf("COUNT(string col) expected 2, got %d", ceng.agg_states[0].acc_i64))

    // zero-as-null interaction with MIN: a parsed 0 is treated as null and skipped,
    // so MIN ignores it. Without the rule, 0 would be the minimum.
    zdefs := []eng.FixateAggDef{
        { op = 2, type_code = u8(bp.FieldType.Int), src_offset = 0, src_length = 5 }, // MIN
    }
    zeng, zarena := make_agg_engine(zdefs)
    defer delete(zarena)
    zeng.config.zero_numerics_as_null = true
    ag.agg_update_record(zeng, transmute([]u8)string("    5"))
    ag.agg_update_record(zeng, transmute([]u8)string("00000"))  // zero -> null, skipped
    ag.agg_update_record(zeng, transmute([]u8)string("    9"))
    testing.expect(t, zeng.agg_states[0].acc_i64 == 5,
        fmt.tprintf("MIN(int) with zero-as-null expected 5 (0 skipped), got %d", zeng.agg_states[0].acc_i64))
}

// ---------------------------------------------------------------------------
// TEST-009: i128_to_biginteger_bytes sign-extension edges (leading 0x00 for a
// positive value whose top data byte has bit 7 set, and a large negative value),
// plus a decimal SUM whose output precision p+10 > 18 (the large/i128 emit path).
// ---------------------------------------------------------------------------
@test
test_biginteger_signext_and_large_decimal_sum :: proc(t: ^testing.T) {
    buf: [16]u8

    // Positive value whose top significant byte has bit 7 set: 0x80 (=128) already
    // covered elsewhere, so use a multi-byte positive: 0x00FF -> needs a leading 0x00.
    // 0x80_00 = 32768: top data byte 0x80 has bit 7 set, must prepend 0x00.
    n := dec.i128_to_biginteger_bytes(32768, buf[:])
    testing.expect(t, n == 3, fmt.tprintf("32768 expected 3 bytes, got %d", n))
    testing.expect(t, buf[0] == 0x00 && buf[1] == 0x80 && buf[2] == 0x00,
        fmt.tprintf("32768 expected [00 80 00], got [%02x %02x %02x]", buf[0], buf[1], buf[2]))

    // Large negative value: -32768 = 0x8000 in two bytes, MSB set and value negative,
    // so no extra leading byte is needed.
    n = dec.i128_to_biginteger_bytes(-32768, buf[:])
    testing.expect(t, n == 2, fmt.tprintf("-32768 expected 2 bytes, got %d", n))
    testing.expect(t, buf[0] == 0x80 && buf[1] == 0x00,
        fmt.tprintf("-32768 expected [80 00], got [%02x %02x]", buf[0], buf[1]))

    // A large negative that needs a leading 0xFF: -129 = ...FF7F. Top data byte 0x7F
    // has bit 7 CLEAR but value is negative, so a leading 0xFF must be prepended.
    n = dec.i128_to_biginteger_bytes(-129, buf[:])
    testing.expect(t, n == 2, fmt.tprintf("-129 expected 2 bytes, got %d", n))
    testing.expect(t, buf[0] == 0xFF && buf[1] == 0x7F,
        fmt.tprintf("-129 expected [FF 7F], got [%02x %02x]", buf[0], buf[1]))

    // Decimal SUM with output precision p+10 > 18 → write_decimal_large path.
    // precision=10, scale=0 → out_prec = 20 > 18, exercises i128 emit.
    defs := []eng.FixateAggDef{
        { op = 1, type_code = u8(bp.FieldType.Decimal), precision = 10, scale = 0, src_offset = 0, src_length = 10 },
    }
    deng, darena := make_agg_engine(defs)
    defer delete(darena)
    ag.agg_update_record(deng, transmute([]u8)string("9999999999")) // 10-digit unscaled
    ag.agg_update_record(deng, transmute([]u8)string("0000000001"))
    testing.expect(t, deng.agg_states[0].acc_i128 == i128(10000000000),
        fmt.tprintf("SUM(decimal) acc_i128 expected 10000000000, got %d", deng.agg_states[0].acc_i128))

    ag.agg_emit_partial(deng)
    drow := deng.row_buffer
    dnull := (1 + 63) / 64 * 8 // 8
    // Large-decimal slot stores (offset<<32)|len pointing at big-endian bytes in the var region.
    slot := (transmute(^u64)&drow[dnull])^
    off := int(slot >> 32)
    blen := int(slot & 0xFFFFFFFF)
    testing.expect(t, blen > 0 && blen <= 16, fmt.tprintf("large decimal byte length out of range: %d", blen))
    // Reconstruct the i128 from the big-endian two's-complement bytes and compare.
    recon: i128 = (drow[off] & 0x80) != 0 ? -1 : 0
    for k in 0..<blen {
        recon = (recon << 8) | i128(drow[off + k])
    }
    testing.expect(t, recon == i128(10000000000),
        fmt.tprintf("reconstructed large-decimal SUM = %d, want 10000000000", recon))
}

// ---------------------------------------------------------------------------
// EDGE-007 (audit-sonnet "EDGE-007"/"TGAP-001"; audit-opus listed too) — RED.
// i128_to_biginteger_bytes(-1) must encode Java BigInteger(-1), i.e. a single
// 0xFF byte. Today, for val == -1 every byte of the 16-byte buffer is 0xFF, so
// sign_byte == 0xFF, the trim loop runs start_idx to 16, and the
// `start_idx == 16` branch hardcodes buf[0]=0 / returns 1 — encoding BigInteger(0)
// instead of -1. This affects any DecimalType(precision>18, scale s) column whose
// unscaled value is -1 (the i128 large-decimal emit path).
//
// The existing test_unsafe_row_encoding/test_biginteger_signext tests cover
// 0, 128, -128, -129, 32768, -32768 — but NOT the all-0xFF (-1) case, so the bug
// is currently unguarded. This test asserts the CORRECT behavior and will fail
// against today's buggy code (it should report byte_count 1 and buf[0]==0x00).
@test
test_biginteger_negative_one_edge007 :: proc(t: ^testing.T) {
    buf: [16]u8

    // -1: two's complement is all 0xFF; the minimal BigInteger encoding is a
    // single 0xFF byte (sign bit set, value -1).
    n := dec.i128_to_biginteger_bytes(-1, buf[:])
    testing.expect(t, n == 1,
        fmt.tprintf("EDGE-007: i128_to_biginteger_bytes(-1) expected 1 byte, got %d", n))
    testing.expect(t, buf[0] == 0xFF,
        fmt.tprintf("EDGE-007: i128_to_biginteger_bytes(-1) expected [FF], got [%02x] (len %d) — encodes BigInteger(0) instead of -1", buf[0], n))

    // Sanity boundaries around -1 that the buggy branch does NOT touch and that
    // must keep working: 0 -> [00], -256 -> [FF 00] (top data byte 0x00 has bit 7
    // clear but value is negative, so a leading 0xFF must be prepended).
    n0 := dec.i128_to_biginteger_bytes(0, buf[:])
    testing.expect(t, n0 == 1 && buf[0] == 0x00,
        fmt.tprintf("EDGE-007 sanity: 0 expected [00], got [%02x] (len %d)", buf[0], n0))

    nn := dec.i128_to_biginteger_bytes(-256, buf[:])
    testing.expect(t, nn == 2 && buf[0] == 0xFF && buf[1] == 0x00,
        fmt.tprintf("EDGE-007 sanity: -256 expected [FF 00], got [%02x %02x] (len %d)", buf[0], buf[1], nn))

    // Drive -1 through the actual i128 decimal parse path that feeds the large
    // emit: parse "-1" at precision 20 (>18 -> i128), scale 0, then serialize.
    // The unscaled value must be exactly -1 and serialize to a single 0xFF byte.
    unscaled, ok := dec.parse_decimal_fast(transmute([]u8)string("-1"), 20, 0, 0)
    testing.expect(t, ok, "EDGE-007: parse_decimal_fast(\"-1\", p=20, s=0) should succeed")
    testing.expect(t, unscaled == -1,
        fmt.tprintf("EDGE-007: parse_decimal_fast(\"-1\") unscaled expected -1, got %d", unscaled))
    nf := dec.i128_to_biginteger_bytes(unscaled, buf[:])
    testing.expect(t, nf == 1 && buf[0] == 0xFF,
        fmt.tprintf("EDGE-007: serialized unscaled -1 expected [FF], got [%02x] (len %d)", buf[0], nf))
}

// ---------------------------------------------------------------------------
// C1 (audit-opus "C1 (HIGH)"; audit-opus T-A test row) — RED.
// check_int_filter parses the field via parse_long (i64) then compares with
// i32(val) == filter.val_int, with NO range check against the Int/Short/Byte
// type. A field value beyond i32 range (e.g. "4294967296" = 2^32) parses fine as
// i64 and truncates to 0, so a pushed predicate `col = 0` WRONGLY keeps the
// record. The full-parse path rejects out-of-range Int fields as corrupt (then
// PERMISSIVE null -> `= 0` is false; DROPMALFORMED drops; FAILFAST errors). The
// correct pushed-filter result is to NOT match (exclude). This test asserts the
// correct behavior and is RED against today's truncating code.
@test
test_filter_int_out_of_range_c1 :: proc(t: ^testing.T) {
    engine_inst, arena_buf := make_filter_engine()
    defer delete(arena_buf)

    // Int column, EqualTo 0. Field "4294967296" (2^32) is out of i32 range; today
    // i32(4294967296) == 0 == val_int wrongly matches. Correct: exclude.
    {
        f := bp.FilterDefinition{
            type_code = .Int, op = .EqualTo, val_int = 0,
            src_offset = 0, src_length = 10,
        }
        rec := transmute([]u8)string("4294967296")
        testing.expect(t, !ps.check_single_filter(engine_inst, rec, &f),
            "C1: Int EqualTo 0 vs out-of-range '4294967296' (truncates to 0) must NOT match")
    }

    // A genuinely in-range Int value of 0 must still match EqualTo 0 (guard against
    // an over-broad fix that rejects everything).
    {
        f := bp.FilterDefinition{
            type_code = .Int, op = .EqualTo, val_int = 0,
            src_offset = 0, src_length = 5,
        }
        rec := transmute([]u8)string("    0")
        testing.expect(t, ps.check_single_filter(engine_inst, rec, &f),
            "C1: in-range Int 0 must still match EqualTo 0")
    }

    // Short analogue: value 40000 > 32767 is out of i16 range. The native filter
    // shares the i32 path (check_single_filter routes Short -> check_int_filter),
    // so it does NOT truncate to i32 — but for type parity with the full-parse
    // Short bounds it must still be excluded. Use EqualTo 40000: today the i32
    // compare matches (40000 fits in i32) even though a Short field cannot hold it.
    {
        f := bp.FilterDefinition{
            type_code = .Short, op = .EqualTo, val_int = 40000,
            src_offset = 0, src_length = 5,
        }
        rec := transmute([]u8)string("40000")
        testing.expect(t, !ps.check_single_filter(engine_inst, rec, &f),
            "C1: Short EqualTo 40000 vs '40000' (out of i16 range) must NOT match")
    }

    // Byte analogue: 200 > 127 is out of i8 range; must be excluded.
    {
        f := bp.FilterDefinition{
            type_code = .Byte, op = .EqualTo, val_int = 200,
            src_offset = 0, src_length = 3,
        }
        rec := transmute([]u8)string("200")
        testing.expect(t, !ps.check_single_filter(engine_inst, rec, &f),
            "C1: Byte EqualTo 200 vs '200' (out of i8 range) must NOT match")
    }
}

// ---------------------------------------------------------------------------
// TEST-010: char_search delimiter at vector boundaries (15/16, 31/32, 63/64),
// a match only in the scalar tail of a 33-byte buffer, and a no-delimiter buffer.
// Exercise the resolved char_search_select() result plus each available variant.
// ---------------------------------------------------------------------------
@test
test_char_search_boundaries :: proc(t: ^testing.T) {
    selected := sh.char_search_select()

    // Run a probe through every variant guaranteed to be safe on this host, plus the
    // resolved one. AVX-512 is gated on CPU features (its instructions fault otherwise).
    run_variants :: proc(t: ^testing.T, selected: sh.CharSearchProc, buf: []u8, c: u8, want: int, label: string) {
        testing.expect(t, selected(raw_data(buf), c, len(buf)) == want,
            fmt.tprintf("%s (selected): want %d", label, want))
        testing.expect(t, sh.char_search_scalar(raw_data(buf), c, len(buf)) == want,
            fmt.tprintf("%s (scalar): want %d", label, want))
        testing.expect(t, sh.char_search_simd128(raw_data(buf), c, len(buf)) == want,
            fmt.tprintf("%s (simd128): want %d", label, want))
        when ODIN_ARCH == .amd64 {
            feats := info.cpu_features()
            if .avx2 in feats {
                testing.expect(t, sh.char_search_avx2(raw_data(buf), c, len(buf)) == want,
                    fmt.tprintf("%s (avx2): want %d", label, want))
            }
            if .avx512f in feats && .avx512bw in feats && .avx512vl in feats {
                testing.expect(t, sh.char_search_avx512(raw_data(buf), c, len(buf)) == want,
                    fmt.tprintf("%s (avx512): want %d", label, want))
            }
        }
    }

    // Boundary indices to probe: last byte of a SIMD block and the first of the next.
    boundaries := []int{15, 16, 31, 32, 63, 64}
    for pos in boundaries {
        buf := make([]u8, 80)
        defer delete(buf)
        for i in 0..<len(buf) do buf[i] = 'a'
        buf[pos] = 'X'
        run_variants(t, selected, buf, 'X', pos, fmt.tprintf("delim at index %d", pos))
    }

    // Match only in the scalar tail of a 33-byte buffer (index 32 is past the 32-byte
    // AVX2 block and the second 16-byte SIMD block, so it falls to the scalar loop).
    {
        buf := make([]u8, 33)
        defer delete(buf)
        for i in 0..<len(buf) do buf[i] = 'a'
        buf[32] = 'Z'
        run_variants(t, selected, buf, 'Z', 32, "scalar-tail match in 33-byte buffer")
    }

    // No-delimiter buffer: every variant returns -1.
    {
        buf := make([]u8, 70)
        defer delete(buf)
        for i in 0..<len(buf) do buf[i] = 'a'
        run_variants(t, selected, buf, 'Q', -1, "no-delimiter buffer")
    }
}

// ---------------------------------------------------------------------------
// TEST-013: parse_f64_fast parity with strconv.parse_f64 for NaN/Inf and the
// empty-after-sign inputs ("-", "+"). The fast kernel must agree on ok and, when
// ok, on the bit pattern (NaN bit patterns may differ, so handle NaN separately).
// ---------------------------------------------------------------------------
@test
test_parse_f64_fast_special :: proc(t: ^testing.T) {
    check :: proc(t: ^testing.T, s: string) {
        fast, ok1 := wr.parse_f64_fast(transmute([]u8)s)
        ref, ok2 := strconv.parse_f64(s)
        testing.expect(t, ok1 == ok2, fmt.tprintf("parse_f64_fast(%q): ok=%v want %v", s, ok1, ok2))
        if ok1 && ok2 {
            // NaN != NaN, so compare NaN-ness rather than bits; otherwise compare bits.
            fast_is_nan := fast != fast
            ref_is_nan := ref != ref
            if ref_is_nan || fast_is_nan {
                testing.expect(t, fast_is_nan == ref_is_nan,
                    fmt.tprintf("parse_f64_fast(%q): NaN-ness mismatch (fast nan=%v ref nan=%v)", s, fast_is_nan, ref_is_nan))
            } else {
                testing.expect(t, transmute(u64)fast == transmute(u64)ref,
                    fmt.tprintf("parse_f64_fast(%q)=%v want %v (bit mismatch)", s, fast, ref))
            }
        }
    }
    specials := []string{
        "NaN", "nan", "Inf", "inf", "Infinity", "-Inf", "+Inf", "-Infinity",
        "-", "+", "", ".", "-.", "+.",
    }
    for s in specials do check(t, s)
}

// ---------------------------------------------------------------------------
// Native filter-evaluation tests (test-coverage H1/H2). The filter comparators
// live in parser/record_parser.odin and only need an engine for its dispatch
// table + config (zero_numerics_as_null, null guard). make_filter_engine builds
// a minimal one (agg_mode off so the filter path mirrors normal parsing).
// ---------------------------------------------------------------------------
make_filter_engine :: proc() -> (engine_inst: ^eng.EngineInstance, arena_buf: []u8) {
    arena_buf = make([]u8, 1024*1024)
    temp_arena: mem.Arena
    mem.arena_init(&temp_arena, arena_buf)
    allocator := mem.arena_allocator(&temp_arena)

    engine_inst, _ = new(eng.EngineInstance, allocator)
    engine_inst.arena = temp_arena
    engine_inst.allocator = allocator

    engine_inst.config.blank_as_null = true
    engine_inst.config.null_guard_len = 0
    engine_inst.config.null_guard = nil
    engine_inst.config.decimal_rounding_mode = .HalfUp

    engine_inst.dispatch = eng.Dispatch{
        char_search   = sh.char_search_select(),
        parse_long    = wr.parse_long_fast,
        parse_f64     = wr.parse_f64_fast,
        parse_decimal = dec.parse_decimal_fast,
    }
    return engine_inst, arena_buf
}

// H1/H2: check_double_filter — Float columns narrow both the field and the
// comparand to f32 precision before comparing.
@test
test_filter_double_and_float :: proc(t: ^testing.T) {
    engine_inst, arena_buf := make_filter_engine()
    defer delete(arena_buf)

    // Double column, EqualTo 1.5. Comparand carried as the f64 bit pattern in val_long.
    {
        f := bp.FilterDefinition{
            type_code = .Double, op = .EqualTo,
            val_long  = transmute(i64)f64(1.5),
            src_offset = 0, src_length = 5,
        }
        rec := transmute([]u8)string("1.500")
        testing.expect(t, ps.check_single_filter(engine_inst, rec, &f),
            "Double EqualTo 1.5 vs '1.500' should pass")
        f.op = .LessThan
        testing.expect(t, !ps.check_single_filter(engine_inst, rec, &f),
            "Double LessThan 1.5 vs '1.500' should fail")
        f.op = .GreaterThan
        rec2 := transmute([]u8)string("2.000")
        testing.expect(t, ps.check_single_filter(engine_inst, rec2, &f),
            "Double GreaterThan 1.5 vs '2.000' should pass")
    }

    // Float column: the f32-narrowing is observable. 0.1 has no exact f32 value;
    // comparand is stored as f64(f32(0.1)) on the Scala side, and the field is
    // narrowed to f32 here, so an exact-equality match holds across the narrowing.
    {
        narrowed := f64(f32(0.1))
        f := bp.FilterDefinition{
            type_code = .Float, op = .EqualTo,
            val_long  = transmute(i64)narrowed,
            src_offset = 0, src_length = 3,
        }
        rec := transmute([]u8)string("0.1")
        testing.expect(t, ps.check_single_filter(engine_inst, rec, &f),
            "Float EqualTo: f32-narrowed field should equal f32-narrowed comparand")

        // Sanity: comparing the same input WITHOUT narrowing (as if Double) would
        // differ from the f32 comparand — proving the narrowing actually fires.
        full := f64(0.1)
        testing.expect(t, full != narrowed, "f64(0.1) and f64(f32(0.1)) must differ (test premise)")
    }

    // A non-parseable Float field excludes the record.
    {
        f := bp.FilterDefinition{
            type_code = .Float, op = .EqualTo,
            val_long  = transmute(i64)f64(1.0),
            src_offset = 0, src_length = 3,
        }
        rec := transmute([]u8)string("abc")
        testing.expect(t, !ps.check_single_filter(engine_inst, rec, &f),
            "unparseable Float field should fail the filter")
    }
}

// H1/H2: check_decimal_filter with precision > 18 (i128 comparison path). Both
// the field and the literal (carried as a string in val_str) are parsed to the
// same unscaled precision/scale, so the i128 comparison is exact.
@test
test_filter_decimal_i128 :: proc(t: ^testing.T) {
    engine_inst, arena_buf := make_filter_engine()
    defer delete(arena_buf)

    // precision=25, scale=4 (>18 → i128 unscaled). Literal "100.0000" → 1000000.
    lit := transmute([]u8)string("100.0000")
    f := bp.FilterDefinition{
        type_code = .Decimal, op = .GreaterThan,
        precision = 25, scale = 4,
        val_str_ptr = raw_data(lit), val_str_len = i32(len(lit)),
        src_offset = 0, src_length = 8,
    }
    // 200.0000 > 100.0000 → pass.
    testing.expect(t, ps.check_single_filter(engine_inst, transmute([]u8)string("200.0000"), &f),
        "Decimal i128 GreaterThan: 200 > 100 should pass")
    // 050.0000 > 100.0000 → fail.
    testing.expect(t, !ps.check_single_filter(engine_inst, transmute([]u8)string("050.0000"), &f),
        "Decimal i128 GreaterThan: 50 > 100 should fail")

    // EqualTo with a large value that exceeds i64 range (proves the i128 path).
    big := transmute([]u8)string("123456789012345.6789") // unscaled 1234567890123456789 (> i32, ~i64)
    f.op = .EqualTo
    f.val_str_ptr = raw_data(big)
    f.val_str_len = i32(len(big))
    f.src_length = u32(len(big))
    testing.expect(t, ps.check_single_filter(engine_inst, transmute([]u8)string("123456789012345.6789"), &f),
        "Decimal i128 EqualTo on a large value should pass")
    testing.expect(t, !ps.check_single_filter(engine_inst, transmute([]u8)string("123456789012345.6788"), &f),
        "Decimal i128 EqualTo: off-by-one unscaled should fail")
}

// H1/H2: check_single_filter null / out-of-bounds short-circuit.
@test
test_filter_null_and_oob :: proc(t: ^testing.T) {
    engine_inst, arena_buf := make_filter_engine()
    defer delete(arena_buf)

    f := bp.FilterDefinition{
        type_code = .Int, op = .EqualTo, val_int = 42,
        src_offset = 0, src_length = 5,
    }
    // Out-of-bounds: src window extends past the record → excluded.
    testing.expect(t, !ps.check_single_filter(engine_inst, transmute([]u8)string("12"), &f),
        "out-of-bounds field window should exclude the record")
    // Null field (blank, blank_as_null=true) → excluded even though it'd "parse".
    testing.expect(t, !ps.check_single_filter(engine_inst, transmute([]u8)string("     "), &f),
        "null (blank) field should exclude the record")
    // A matching non-null value passes.
    testing.expect(t, ps.check_single_filter(engine_inst, transmute([]u8)string("   42"), &f),
        "Int EqualTo 42 vs '   42' should pass")

    // zero-as-null: a parsed 0 is treated as null and fails.
    engine_inst.config.zero_numerics_as_null = true
    f.val_int = 0
    testing.expect(t, !ps.check_single_filter(engine_inst, transmute([]u8)string("    0"), &f),
        "zero-as-null: a 0 Int field should be treated as null and excluded")
}

// H1/H2: check_bool_filter — only EqualTo is pushed for booleans; ordering ops
// pass through (record kept).
@test
test_filter_boolean_equalto_only :: proc(t: ^testing.T) {
    engine_inst, arena_buf := make_filter_engine()
    defer delete(arena_buf)

    f := bp.FilterDefinition{
        type_code = .Boolean, op = .EqualTo, val_int = 1, // target = true
        src_offset = 0, src_length = 5,
    }
    testing.expect(t, ps.check_single_filter(engine_inst, transmute([]u8)string("true "), &f),
        "Boolean EqualTo true vs 'true' should pass")
    testing.expect(t, !ps.check_single_filter(engine_inst, transmute([]u8)string("false"), &f),
        "Boolean EqualTo true vs 'false' should fail")

    f.val_int = 0 // target = false
    testing.expect(t, ps.check_single_filter(engine_inst, transmute([]u8)string("false"), &f),
        "Boolean EqualTo false vs 'false' should pass")

    // A non-EqualTo op on a Boolean passes through (kept), regardless of value.
    f.op = .LessThan
    f.val_int = 1
    testing.expect(t, ps.check_single_filter(engine_inst, transmute([]u8)string("false"), &f),
        "Boolean LessThan (not pushed) should pass through / keep the record")
}

// ===========================================================================
// NEW tests for remaining audit gaps (MED/LOW). Each cites its gap ID + source.
// Some are characterization tests for items that turned out already-correct
// (flagged GREEN below); the rest assert desired behavior and are RED for a real
// defect.
// ===========================================================================

// ---------------------------------------------------------------------------
// BUG-007 (audit-sonnet "BUG-007 (LOW)", *cleared on re-analysis*) — CHARACTERIZATION.
// parse_f64_fast on "-0.0" must produce IEEE -0.0 (bit pattern 0x8000000000000000),
// matching the strconv scalar fallback, NOT +0.0. The audit initially suspected
// the fast path drops the sign for a zero mantissa, then cleared it (Odin's
// `neg ? -f : f` with f==0.0 yields -0.0). This locks that in as a regression
// guard. Expected: GREEN (verified-correct, not a bug).
@test
test_parse_f64_negative_zero_bug007 :: proc(t: ^testing.T) {
    neg_zero, ok := wr.parse_f64_fast(transmute([]u8)string("-0.0"))
    testing.expect(t, ok, "parse_f64_fast(\"-0.0\") should succeed")
    testing.expect(t, transmute(u64)neg_zero == 0x8000000000000000,
        fmt.tprintf("BUG-007: parse_f64_fast(\"-0.0\") must be IEEE -0.0 (bits 8000...0), got bits %x", transmute(u64)neg_zero))

    // Sanity: plain "0.0" is +0.0 (bits 0), so the two are bit-distinct.
    pos_zero, ok2 := wr.parse_f64_fast(transmute([]u8)string("0.0"))
    testing.expect(t, ok2, "parse_f64_fast(\"0.0\") should succeed")
    testing.expect(t, transmute(u64)pos_zero == 0,
        fmt.tprintf("BUG-007: parse_f64_fast(\"0.0\") must be +0.0 (bits 0), got bits %x", transmute(u64)pos_zero))

    // "-0" (no fraction) should also be -0.0.
    nz2, ok3 := wr.parse_f64_fast(transmute([]u8)string("-0"))
    testing.expect(t, ok3, "parse_f64_fast(\"-0\") should succeed")
    testing.expect(t, transmute(u64)nz2 == 0x8000000000000000,
        fmt.tprintf("BUG-007: parse_f64_fast(\"-0\") must be IEEE -0.0, got bits %x", transmute(u64)nz2))
}

// ---------------------------------------------------------------------------
// E5 / FIX-004 (audit-opus "E5 (LOW)"; FIX-004 reservation) — CHARACTERIZATION.
// latin1_to_utf8_size / latin1_to_utf8_copy underpin the worst-case 2x var-space
// reservation for ISO-8859-1 string fields. Verify the transcode: ASCII (<128)
// stays 1 byte, high Latin-1 bytes (>=128) expand to a 2-byte UTF-8 sequence, and
// the expansion never exceeds 2x. (The deeper E5 concern — a nested/array Latin-1
// element overrunning a pre-sliced buffer near max_row_size — needs the full
// array/struct writer pipeline and is listed as non-unit-testable in the report.)
// Expected: GREEN (verified-correct helpers).
@test
test_latin1_utf8_expansion_e5 :: proc(t: ^testing.T) {
    // 'A' (0x41, ASCII), 'é' (0xE9), 'ÿ' (0xFF): 1 + 2 + 2 = 5 bytes.
    src := []u8{0x41, 0xE9, 0xFF}
    sz := wr.latin1_to_utf8_size(src)
    testing.expect(t, sz == 5, fmt.tprintf("E5: latin1_to_utf8_size expected 5, got %d", sz))
    testing.expect(t, sz <= 2 * len(src), "E5: UTF-8 size must never exceed 2x the Latin-1 length")

    dst := make([]u8, sz)
    defer delete(dst)
    wr.latin1_to_utf8_copy(dst, src)
    // 0x41 -> 41 ; 0xE9 -> C3 A9 ; 0xFF -> C3 BF
    expect := []u8{0x41, 0xC3, 0xA9, 0xC3, 0xBF}
    ok := len(dst) == len(expect)
    if ok {
        for i in 0..<len(expect) do if dst[i] != expect[i] { ok = false; break }
    }
    testing.expect(t, ok, fmt.tprintf("E5: latin1_to_utf8_copy expected [41 C3 A9 C3 BF], got [% x]", dst))

    // All-ASCII stays exactly 1x (no expansion).
    ascii := transmute([]u8)string("hello")
    testing.expect(t, wr.latin1_to_utf8_size(ascii) == 5, "E5: all-ASCII Latin-1 must be 1x")
}

// ---------------------------------------------------------------------------
// TGAP-004 (audit-sonnet "TGAP-004") — CHARACTERIZATION.
// compute_fixed_bounds_safe must return false when an Array/Struct instruction's
// src_offset exceeds record_length (so the hot path keeps its per-field bounds
// checks rather than treating the schedule as statically safe). The audit feared
// such a schedule could "pass the safe-bounds check and later cause OOB"; the
// production code DOES guard it (main.odin: `inst.src_offset > rl -> false`), so
// this verifies the guard holds. Also checks scalar OOB and the all-in-bounds
// happy path. Expected: GREEN (verified-correct).
@test
test_compute_fixed_bounds_safe_tgap004 :: proc(t: ^testing.T) {
    mk :: proc() -> ^eng.EngineInstance {
        e := new(eng.EngineInstance)
        e.config.record_length = 20
        return e
    }

    // (1) Array whose src_offset (24) exceeds record_length (20) -> NOT safe.
    {
        e := mk(); defer free(e)
        insts := []bp.ParseInstruction{
            { type_code = .Array, src_offset = 24, src_length = 0, array_count = 1, array_element_len = 4 },
        }
        e.schedule.instructions = insts
        testing.expect(t, !compute_fixed_bounds_safe(e),
            "TGAP-004: Array src_offset (24) > record_length (20) must be NOT fixed-bounds-safe")
    }

    // (2) Struct whose src_offset (40) exceeds record_length (20) -> NOT safe.
    {
        e := mk(); defer free(e)
        insts := []bp.ParseInstruction{
            { type_code = .Struct, src_offset = 40, src_length = 0, nested_count = 0 },
        }
        e.schedule.instructions = insts
        testing.expect(t, !compute_fixed_bounds_safe(e),
            "TGAP-004: Struct src_offset (40) > record_length (20) must be NOT fixed-bounds-safe")
    }

    // (3) Scalar field running past record_length -> NOT safe.
    {
        e := mk(); defer free(e)
        insts := []bp.ParseInstruction{
            { type_code = .Int, src_offset = 18, src_length = 5 }, // 18+5=23 > 20
        }
        e.schedule.instructions = insts
        testing.expect(t, !compute_fixed_bounds_safe(e),
            "TGAP-004: scalar src_offset+src_length (23) > record_length (20) must be NOT fixed-bounds-safe")
    }

    // (4) Happy path: every field fits within record_length -> safe.
    {
        e := mk(); defer free(e)
        insts := []bp.ParseInstruction{
            { type_code = .Int,    src_offset = 0,  src_length = 4 },
            { type_code = .String, src_offset = 4,  src_length = 16 }, // 4+16=20 == rl
        }
        e.schedule.instructions = insts
        testing.expect(t, compute_fixed_bounds_safe(e),
            "TGAP-004: all fields within record_length must be fixed-bounds-safe")
    }

    // (5) record_length <= 0 (delimited mode) is never bounds-safe.
    {
        e := new(eng.EngineInstance); defer free(e)
        e.config.record_length = 0
        insts := []bp.ParseInstruction{ { type_code = .Int, src_offset = 0, src_length = 4 } }
        e.schedule.instructions = insts
        testing.expect(t, !compute_fixed_bounds_safe(e),
            "TGAP-004: record_length 0 (delimited) must NOT be fixed-bounds-safe")
    }
}

// ---------------------------------------------------------------------------
// EDGE-006 (audit-sonnet "EDGE-006") — CHARACTERIZATION.
// parse_decimal_fast at the exact precision limit: value == 10^p - 1 must be
// ACCEPTED and value == 10^p must be REJECTED, on both the i64 fast path
// (precision <= 18) and the i128 path (precision >= 19). This locks the boundary
// of the `state.accum >= 10^precision` limit check. (TEST-002 covers overflow at
// p=3/4/19/38; this adds the i128-path exact 10^p-1 acceptance boundary, which
// TEST-002 does not.) Expected: GREEN (verified-correct).
@test
test_decimal_precision_exact_boundary_edge006 :: proc(t: ^testing.T) {
    // i64 path, precision 5: 99999 (10^5-1) accepted, 100000 (10^5) rejected.
    v, ok := dec.parse_decimal_fast(transmute([]u8)string("99999"), 5, 0, 0)
    testing.expect(t, ok && v == 99999,
        fmt.tprintf("EDGE-006: p5 99999 (10^5-1) must be accepted, got ok=%v v=%d", ok, v))
    _, ok2 := dec.parse_decimal_fast(transmute([]u8)string("100000"), 5, 0, 0)
    testing.expect(t, !ok2, "EDGE-006: p5 100000 (10^5) must be rejected")

    // i128 path, precision 19: 10^19-1 (nineteen 9s) accepted, 10^19 rejected.
    nines19 := transmute([]u8)string("9999999999999999999") // 19 digits
    v3, ok3 := dec.parse_decimal_fast(nines19, 19, 0, 0)
    testing.expect(t, ok3 && v3 == i128(9999999999999999999),
        fmt.tprintf("EDGE-006: p19 (10^19-1) must be accepted, got ok=%v v=%d", ok3, v3))
    pow19 := transmute([]u8)string("10000000000000000000") // 20 digits = 10^19
    _, ok4 := dec.parse_decimal_fast(pow19, 19, 0, 0)
    testing.expect(t, !ok4, "EDGE-006: p19 10^19 must be rejected")
}

// ---------------------------------------------------------------------------
// FIX-003: the -2 stall handshake must observe EOF and report end-of-stream
// rather than spinning on a stale eof_signaled read. eof_signaled is now written
// with Release (fixate_signal_eof) and read with Acquire (eof_is_signaled), so a
// stalled consumer that returns -2 must, after EOF is signaled, report 0 (EOF) on
// the next call — never -2 again. Single-threaded guard for the visibility window
// (the counting semaphore + guaranteed EOF post already preclude a hang).
// ---------------------------------------------------------------------------
@test
test_fix003_eof_wakes_stalled_consumer :: proc(t: ^testing.T) {
    saved_context := context

    children := [2]bp.FieldDefinition {
        { type_code = .String, offset = 0, length = 5 },
        { type_code = .Int, offset = 5, length = 5 },
    }
    blueprint := bp.FieldDefinition {
        type_code = .Struct, offset = 0, length = 10,
        nested_fields = transmute([^]bp.FieldDefinition)&children[0], field_count = 2,
    }
    config := eng.EngineConfig {
        mode = .FailFast, compressed = false, corrupt_field_idx = -1,
        record_length = 0, header_field_idx = -1, trailer_field_idx = -1, record_type_col_idx = -1,
    }

    size := fixate_get_required_memory_size(&blueprint, nil, nil, &config, 1024, 0, 0, nil, 1024 * 1024)
    arena_buf := make([]u8, size)
    defer delete(arena_buf)
    engine_ptr := fixate_initialize(&blueprint, nil, nil, &config, 1024, '\n', raw_data(arena_buf), len(arena_buf), 0, 0, nil, 1024 * 1024)
    context = saved_context
    testing.expect(t, engine_ptr != nil, "Expected non-nil engine handle")

    ptrs:  [4]uintptr
    sizes: [4]i32

    // No data pushed and EOF not signaled: the consumer must report a stall (-2).
    r1 := fixate_next_rows(engine_ptr, 4, raw_data(ptrs[:]), raw_data(sizes[:]))
    context = saved_context
    testing.expect(t, r1 == -2, fmt.tprintf("Expected -2 (stalled), got %d", r1))

    // After Release-write of eof_signaled, the next call must observe it via the Acquire read
    // and report EOF (0 rows) — never -2 again. This is the FIX-003 regression guard.
    fixate_signal_eof(engine_ptr)
    r2 := fixate_next_rows(engine_ptr, 4, raw_data(ptrs[:]), raw_data(sizes[:]))
    context = saved_context
    testing.expect(t, r2 == 0, fmt.tprintf("Expected 0 (EOF) after signal_eof, got %d", r2))

    fixate_destroy(engine_ptr)
    context = saved_context
}

// ---------------------------------------------------------------------------
// Panic-allocator support: the _corrupt_record column's worst case is reserved in
// the row buffer from the KNOWN record length (calculate_corrupt_reserve), so the
// emitted row is provably <= max_row_size and the writer never grows (which would
// allocate). Locks the reserve math and that the arena grows when a corrupt column
// is present.
// ---------------------------------------------------------------------------
@test
test_corrupt_record_reserve :: proc(t: ^testing.T) {
    children := [2]bp.FieldDefinition {
        { type_code = .String, offset = 0, length = 5 },
        { type_code = .Int, offset = 5, length = 5 },
    }
    blueprint := bp.FieldDefinition {
        type_code = .Struct, offset = 0, length = 10,
        nested_fields = transmute([^]bp.FieldDefinition)&children[0], field_count = 2,
    }

    // Fixed-width: cap is exactly record_length (a valid record is never truncated); reserve 2x.
    res_fw, raw_fw := bp.calculate_corrupt_reserve(&blueprint, 10, 0)
    testing.expect(t, raw_fw == 10,  fmt.tprintf("fixed-width cap want 10, got %d", raw_fw))
    testing.expect(t, res_fw == 20,  fmt.tprintf("fixed-width reserve want 20, got %d", res_fw))

    // Delimited: cap = max field extent (5+5=10) + headroom; reserve 2x.
    res_d, raw_d := bp.calculate_corrupt_reserve(&blueprint, 0, 0)
    testing.expect(t, raw_d == 10 + bp.CORRUPT_HEADROOM, fmt.tprintf("delim cap want %d, got %d", 10 + bp.CORRUPT_HEADROOM, raw_d))
    testing.expect(t, res_d == 2 * (10 + bp.CORRUPT_HEADROOM), fmt.tprintf("delim reserve want %d, got %d", 2 * (10 + bp.CORRUPT_HEADROOM), res_d))

    // No corrupt column configured: nothing reserved.
    res_n, raw_n := bp.calculate_corrupt_reserve(&blueprint, 10, -1)
    testing.expect(t, res_n == 0 && raw_n == 0, "no corrupt column must reserve 0")

    // The required arena size must grow when a corrupt column is configured (the reserve lands
    // in the row buffer), so fixate_initialize can never over-run the caller arena.
    cfg_no  := eng.EngineConfig{ corrupt_field_idx = -1, record_length = 10, header_field_idx = -1, trailer_field_idx = -1, record_type_col_idx = -1 }
    cfg_yes := eng.EngineConfig{ corrupt_field_idx =  0, record_length = 10, header_field_idx = -1, trailer_field_idx = -1, record_type_col_idx = -1 }
    sz_no  := fixate_get_required_memory_size(&blueprint, nil, nil, &cfg_no,  1024, 0, 0, nil, 1024 * 1024)
    sz_yes := fixate_get_required_memory_size(&blueprint, nil, nil, &cfg_yes, 1024, 0, 0, nil, 1024 * 1024)
    testing.expect(t, sz_yes > sz_no, fmt.tprintf("corrupt-column arena should be larger: %d vs %d", sz_yes, sz_no))
}

// ---------------------------------------------------------------------------
// Capabilities: fixate_get_capabilities reports a populated struct (correct ABI
// version, a resolved SIMD tier, and a non-empty arch label) so the JVM client can
// log the runtime optimization level.
// ---------------------------------------------------------------------------
@test
test_capabilities_populated :: proc(t: ^testing.T) {
    saved_context := context

    children := [2]bp.FieldDefinition {
        { type_code = .String, offset = 0, length = 5 },
        { type_code = .Int, offset = 5, length = 5 },
    }
    blueprint := bp.FieldDefinition {
        type_code = .Struct, offset = 0, length = 10,
        nested_fields = transmute([^]bp.FieldDefinition)&children[0], field_count = 2,
    }
    config := eng.EngineConfig {
        mode = .FailFast, compressed = false, corrupt_field_idx = -1,
        record_length = 0, header_field_idx = -1, trailer_field_idx = -1, record_type_col_idx = -1,
    }

    size := fixate_get_required_memory_size(&blueprint, nil, nil, &config, 1024, 0, 0, nil, 1024 * 1024)
    arena_buf := make([]u8, size)
    defer delete(arena_buf)
    engine_ptr := fixate_initialize(&blueprint, nil, nil, &config, 1024, '\n', raw_data(arena_buf), len(arena_buf), 0, 0, nil, 1024 * 1024)
    context = saved_context
    testing.expect(t, engine_ptr != nil, "Expected non-nil engine handle")

    caps: eng.EngineCapabilities
    fixate_get_capabilities(engine_ptr, &caps)
    context = saved_context

    testing.expect(t, caps.abi_version == eng.CAPABILITIES_ABI_VERSION,
        fmt.tprintf("caps abi want %d, got %d", eng.CAPABILITIES_ABI_VERSION, caps.abi_version))
    testing.expect(t, caps.simd_tier <= u8(sh.SimdTier.Avx512),
        fmt.tprintf("caps simd_tier out of range: %d", caps.simd_tier))
    testing.expect(t, caps.arch_name[0] != 0, "caps arch_name must be non-empty")
    testing.expect(t, caps.simd_name[0] != 0, "caps simd_name must be non-empty")

    fixate_destroy(engine_ptr)
    context = saved_context
}

// ---------------------------------------------------------------------------
// R2 (DPP / large In): fixate_get_required_memory_size must reserve the ACTUAL
// per-filter val_str_len (the In value-set blob), not a flat slack — otherwise a
// large runtime-DPP key set deep-copied at init_filters would over-run the arena.
// ---------------------------------------------------------------------------
@test
test_r2_large_in_filter_sizing :: proc(t: ^testing.T) {
    children := [2]bp.FieldDefinition {
        { type_code = .String, offset = 0, length = 5 },
        { type_code = .Long,   offset = 5, length = 12 },
    }
    blueprint := bp.FieldDefinition {
        type_code = .Struct, offset = 0, length = 17,
        nested_fields = transmute([^]bp.FieldDefinition)&children[0], field_count = 2,
    }
    config := eng.EngineConfig {
        mode = .FailFast, compressed = false, corrupt_field_idx = -1,
        record_length = 0, header_field_idx = -1, trailer_field_idx = -1, record_type_col_idx = -1,
    }

    size0 := fixate_get_required_memory_size(&blueprint, nil, nil, &config, 1024, 0, 0, nil, 1024 * 1024)

    // A large In blob (e.g. 4000 packed i64 keys = 32000 bytes), like a broadcast DPP key set.
    BLOB :: 32000
    blob := make([]u8, BLOB); defer delete(blob)
    filt := bp.FilterDefinition {
        field_idx = 1, type_code = .Long, op = .In,
        val_int = 4000,
        val_str_ptr = raw_data(blob), val_str_len = BLOB,
        src_offset = 5, src_length = 12,
    }
    size1 := fixate_get_required_memory_size(&blueprint, nil, nil, &config, 1024, 0, 1, &filt, 1024 * 1024)

    // The size with the filter must exceed the size without it by at least the blob length,
    // so init_filters' deep copy of the blob fits inside the caller-allocated arena.
    testing.expect(t, size1 - size0 >= BLOB,
        fmt.tprintf("R2: arena must grow by >= blob (%d), grew by %d", BLOB, size1 - size0))
}

// ---------------------------------------------------------------------------
// V2 Predicate pushdown: a predicate TREE (Or over two EqualTo leaves) set via
// fixate_set_predicate_nodes must evaluate with OR semantics — something the flat
// AND-only filter list cannot express. id == "00005" OR id == "00007".
// ---------------------------------------------------------------------------
@test
test_predicate_tree_or :: proc(t: ^testing.T) {
    saved_context := context

    children := [2]bp.FieldDefinition {
        { type_code = .String, offset = 0, length = 5 },
        { type_code = .String, offset = 5, length = 5 },
    }
    blueprint := bp.FieldDefinition {
        type_code = .Struct, offset = 0, length = 10,
        nested_fields = transmute([^]bp.FieldDefinition)&children[0], field_count = 2,
    }
    config := eng.EngineConfig {
        mode = .FailFast, compressed = false, corrupt_field_idx = -1,
        record_length = 0, header_field_idx = -1, trailer_field_idx = -1, record_type_col_idx = -1,
    }

    // Two EqualTo leaves on the id column (offset 0, len 5).
    v0 := transmute([]u8)string("00005")
    v1 := transmute([]u8)string("00007")
    filts := [2]bp.FilterDefinition {
        { field_idx = 0, type_code = .String, op = .EqualTo, val_str_ptr = raw_data(v0), val_str_len = 5, src_offset = 0, src_length = 5 },
        { field_idx = 0, type_code = .String, op = .EqualTo, val_str_ptr = raw_data(v1), val_str_len = 5, src_offset = 0, src_length = 5 },
    }
    // Tree: nodes[0]=Leaf(0), nodes[1]=Leaf(1), nodes[2]=Or(0,1). Root = last node.
    nodes := [3]bp.FilterNode {
        { kind = .Leaf, child_a = 0 },
        { kind = .Leaf, child_a = 1 },
        { kind = .Or,   child_a = 0, child_b = 1 },
    }

    // 5 records; ids: 00000, 00005, 00007, 00009, 00005. OR matches rec1, rec2, rec4 => 3 rows.
    data := transmute([]u8)string("00000AAAAA\n00005BBBBB\n00007CCCCC\n00009DDDDD\n00005EEEEE\n")

    size := fixate_get_required_memory_size(&blueprint, nil, nil, &config, 1024, 0, 2, &filts[0], 1024 * 1024)
    arena_buf := make([]u8, size); defer delete(arena_buf)
    engine_ptr := fixate_initialize(&blueprint, nil, nil, &config, 1024, '\n', raw_data(arena_buf), len(arena_buf), 0, 2, &filts[0], 1024 * 1024)
    context = saved_context
    testing.expect(t, engine_ptr != nil, "engine")

    fixate_set_predicate_nodes(engine_ptr, 3, &nodes[0])
    context = saved_context

    rb1_addr := fixate_get_raw_buffer_address(engine_ptr)
    rb1_hdr := transmute(^rb.RingBuffer1Header)rb1_addr
    rb1_data_ptr := rawptr(uintptr(rb1_addr) + uintptr(size_of(rb.RingBuffer1Header)))
    mem.copy(rb1_data_ptr, &data[0], len(data))
    rb1_hdr.write_ptr = i64(len(data))
    fixate_notify_pushed(engine_ptr)
    fixate_signal_eof(engine_ptr)

    ptrs:  [64]uintptr
    sizes: [64]i32
    total := 0
    for {
        r := fixate_next_rows(engine_ptr, 64, raw_data(ptrs[:]), raw_data(sizes[:]))
        if r > 0 { total += int(r); continue }
        break
    }
    context = saved_context
    testing.expect(t, total == 3, fmt.tprintf("OR(id=00005, id=00007) should keep 3 rows, got %d", total))

    fixate_destroy(engine_ptr)
    context = saved_context
}

// ---------------------------------------------------------------------------
// V2 function-call leaves (Proposal 00 Phase 2): CharLength / StringEndsWith /
// SubstringEq are pure byte ops on the trimmed field — no String materialization.
// ---------------------------------------------------------------------------
@test
test_filter_function_call_leaves :: proc(t: ^testing.T) {
    // length(col) == 3
    f_eq := bp.FilterDefinition{ op = .CharLength, precision = 0, val_int = 3 }
    testing.expect(t,  ps.check_char_length_filter(transmute([]u8)string("abc"),  &f_eq))
    testing.expect(t, !ps.check_char_length_filter(transmute([]u8)string("abcd"), &f_eq))
    // length(col) >= 3 (precision 4 = GreaterThanOrEqual)
    f_ge := bp.FilterDefinition{ op = .CharLength, precision = 4, val_int = 3 }
    testing.expect(t,  ps.check_char_length_filter(transmute([]u8)string("abcd"), &f_ge))
    testing.expect(t, !ps.check_char_length_filter(transmute([]u8)string("ab"),   &f_ge))

    // endswith(col, "ng")
    suf := transmute([]u8)string("ng")
    f_ends := bp.FilterDefinition{ op = .StringEndsWith, val_str_ptr = raw_data(suf), val_str_len = 2 }
    testing.expect(t,  ps.check_ends_with_filter(transmute([]u8)string("parsing"), &f_ends))
    testing.expect(t, !ps.check_ends_with_filter(transmute([]u8)string("parser"),  &f_ends))

    // year(date)=2025 on a yyyyMMdd field => substring[0:4] == "2025"
    yr := transmute([]u8)string("2025")
    f_yr := bp.FilterDefinition{ op = .SubstringEq, val_int = 0, val_str_ptr = raw_data(yr), val_str_len = 4 }
    testing.expect(t,  ps.check_substring_eq_filter(transmute([]u8)string("20250115"), &f_yr))
    testing.expect(t, !ps.check_substring_eq_filter(transmute([]u8)string("20240115"), &f_yr))
    // month(date)=01 => substring[4:6] == "01"
    mo := transmute([]u8)string("01")
    f_mo := bp.FilterDefinition{ op = .SubstringEq, val_int = 4, val_str_ptr = raw_data(mo), val_str_len = 2 }
    testing.expect(t,  ps.check_substring_eq_filter(transmute([]u8)string("20250115"), &f_mo))
    testing.expect(t, !ps.check_substring_eq_filter(transmute([]u8)string("20250215"), &f_mo))
}

// ---------------------------------------------------------------------------
// Pushed TABLESAMPLE (Proposal 01): an approximate, deterministic, seed-respecting
// Bernoulli sampler. ~rate of rows survive; the same seed gives the same set; a
// rate >= 1 disables sampling (keep all).
// ---------------------------------------------------------------------------
@test
test_table_sample :: proc(t: ^testing.T) {
    saved_context := context

    child := bp.FieldDefinition{ type_code = .Int, offset = 0, length = 5 }
    blueprint := bp.FieldDefinition {
        type_code = .Struct, offset = 0, length = 5,
        nested_fields = transmute([^]bp.FieldDefinition)&child, field_count = 1,
    }
    config := eng.EngineConfig {
        mode = .FailFast, compressed = false, corrupt_field_idx = -1,
        record_length = 5, header_field_idx = -1, trailer_field_idx = -1, record_type_col_idx = -1,
    }

    N :: 400
    sb := strings.builder_make(); defer strings.builder_destroy(&sb)
    for i in 0..<N do fmt.sbprintf(&sb, "%05d", i) // fixed-width 5-byte records, no delimiter
    data := transmute([]u8)strings.to_string(sb)

    run_count :: proc(blueprint: ^bp.FieldDefinition, config: ^eng.EngineConfig, data: []u8, rate: f64, seed: i64) -> int {
        sc := context
        size := fixate_get_required_memory_size(blueprint, nil, nil, config, 1024, 0, 0, nil, 1024 * 1024)
        arena_buf := make([]u8, size); defer delete(arena_buf)
        eng_ptr := fixate_initialize(blueprint, nil, nil, config, 1024, '\n', raw_data(arena_buf), len(arena_buf), 0, 0, nil, 1024 * 1024)
        context = sc
        fixate_set_sample(eng_ptr, rate, seed)
        context = sc
        hdr := transmute(^rb.RingBuffer1Header)fixate_get_raw_buffer_address(eng_ptr)
        dptr := rawptr(uintptr(fixate_get_raw_buffer_address(eng_ptr)) + uintptr(size_of(rb.RingBuffer1Header)))
        mem.copy(dptr, raw_data(data), len(data))
        hdr.write_ptr = i64(len(data))
        fixate_notify_pushed(eng_ptr)
        fixate_signal_eof(eng_ptr)
        ptrs: [512]uintptr; sizes: [512]i32
        total := 0
        for {
            r := fixate_next_rows(eng_ptr, 512, raw_data(ptrs[:]), raw_data(sizes[:]))
            if r > 0 { total += int(r); continue }
            break
        }
        fixate_destroy(eng_ptr)
        context = sc
        return total
    }

    // rate = 0.5: ~200 of 400 rows; tolerate statistical spread.
    c1 := run_count(&blueprint, &config, data, 0.5, 42)
    testing.expect(t, c1 >= 140 && c1 <= 260, fmt.tprintf("sample(0.5) kept %d/400, want ~200", c1))
    // Determinism: identical seed -> identical count.
    c2 := run_count(&blueprint, &config, data, 0.5, 42)
    testing.expect(t, c1 == c2, fmt.tprintf("same seed must be deterministic: %d vs %d", c1, c2))
    // Disabled (rate >= 1): keep all.
    cAll := run_count(&blueprint, &config, data, 1.0, 42)
    testing.expect(t, cAll == N, fmt.tprintf("rate>=1 keeps all, got %d", cAll))
    context = saved_context
}

// ---------------------------------------------------------------------------
// Partition short-circuit (Proposal 04): with a pushed filter on a column that is
// constant per file, the engine decides the whole file from its first record. A
// matching file emits all rows; a non-matching file emits none (aborted early).
// ---------------------------------------------------------------------------
@test
test_partition_short_circuit :: proc(t: ^testing.T) {
    saved_context := context

    run :: proc(id_const: string, want: int) -> int {
        sc := context
        children := [2]bp.FieldDefinition {
            { type_code = .String, offset = 0, length = 5 },
            { type_code = .String, offset = 5, length = 5 },
        }
        blueprint := bp.FieldDefinition {
            type_code = .Struct, offset = 0, length = 10,
            nested_fields = transmute([^]bp.FieldDefinition)&children[0], field_count = 2,
        }
        config := eng.EngineConfig {
            mode = .FailFast, compressed = false, corrupt_field_idx = -1,
            record_length = 0, header_field_idx = -1, trailer_field_idx = -1, record_type_col_idx = -1,
        }
        target := transmute([]u8)string("00002")
        filt := bp.FilterDefinition {
            field_idx = 0, type_code = .String, op = .EqualTo,
            val_str_ptr = raw_data(target), val_str_len = 5, src_offset = 0, src_length = 5,
        }
        // 3 records, all with the same (constant-per-file) id.
        data := transmute([]u8)fmt.tprintf("%sAAAAA\n%sBBBBB\n%sCCCCC\n", id_const, id_const, id_const)

        size := fixate_get_required_memory_size(&blueprint, nil, nil, &config, 1024, 0, 1, &filt, 1024 * 1024)
        arena_buf := make([]u8, size); defer delete(arena_buf)
        e := fixate_initialize(&blueprint, nil, nil, &config, 1024, '\n', raw_data(arena_buf), len(arena_buf), 0, 1, &filt, 1024 * 1024)
        context = sc
        fixate_set_partition_short_circuit(e, true)
        context = sc
        hdr := transmute(^rb.RingBuffer1Header)fixate_get_raw_buffer_address(e)
        dptr := rawptr(uintptr(fixate_get_raw_buffer_address(e)) + uintptr(size_of(rb.RingBuffer1Header)))
        mem.copy(dptr, raw_data(data), len(data))
        hdr.write_ptr = i64(len(data))
        fixate_notify_pushed(e); fixate_signal_eof(e)
        ptrs: [16]uintptr; sizes: [16]i32
        total := 0
        for {
            r := fixate_next_rows(e, 16, raw_data(ptrs[:]), raw_data(sizes[:]))
            if r > 0 { total += int(r); continue }
            break
        }
        fixate_destroy(e); context = sc
        return total
    }

    // File whose constant id == "00002" matches the filter -> all 3 rows.
    testing.expect(t, run("00002", 3) == 3, "matching partition file should emit all rows")
    // File whose constant id == "00001" fails -> aborted after the first record -> 0 rows.
    testing.expect(t, run("00001", 0) == 0, "non-matching partition file should emit no rows")
    context = saved_context
}
