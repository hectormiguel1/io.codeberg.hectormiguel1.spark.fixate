package fixate

import "core:testing"
import "core:fmt"
import "core:mem"
import "core:time"

import bp "./blueprint"
import rb "./ring_buffer"
import sh "./search"
import dec "./decimal"
import eng "./engine"
import wr "./writer"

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
    
    size := fixate_get_required_memory_size(&blueprint, nil, nil, &config, 4, 1024, 4, 0, 0, nil)
    arena_buf := make([]u8, size)
    defer delete(arena_buf)

    engine_ptr := fixate_initialize(&blueprint, nil, nil, &config, 4, 1024, 4, '\n', raw_data(arena_buf), len(arena_buf), 0, 0, nil)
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
