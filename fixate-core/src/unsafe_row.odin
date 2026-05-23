package fixate

import "core:mem"

// UnsafeRowWriter helps build a Spark UnsafeRow into a pre-allocated byte slice.
UnsafeRowWriter :: struct {
    buffer:             []u8,
    field_count:        u32,
    null_bitset_size:   int,
    current_var_offset: int,
}

// Initializes the writer to target a specific pre-allocated byte slice.
row_writer_init :: proc(writer: ^UnsafeRowWriter, buffer: []u8, field_count: u32) {
    writer.buffer = buffer
    writer.field_count = field_count
    writer.null_bitset_size = int((field_count + 63) / 64) * 8
    writer.current_var_offset = writer.null_bitset_size + int(field_count) * 8
    
    // Zero out the header and fixed field section to clean up any old data.
    // We only need to zero up to the start of the variable-length section.
    if len(buffer) > 0 {
        mem.zero(raw_data(buffer), min(len(buffer), writer.current_var_offset))
    }
}

// Writes a NULL value to the specified field index.
row_writer_write_null :: proc(writer: ^UnsafeRowWriter, field_idx: u32) {
    word_idx := field_idx / 64
    bit_idx := field_idx % 64
    
    // Set the bit in the null bit-set word
    word_ptr := transmute(^u64)&writer.buffer[word_idx * 8]
    word_ptr^ |= (u64(1) << uint(bit_idx))
    
    // Write 0 to the fixed field slot
    slot_offset := writer.null_bitset_size + int(field_idx) * 8
    slot_ptr := transmute(^u64)&writer.buffer[slot_offset]
    slot_ptr^ = 0
}

// Clears the NULL bit for the specified field index.
row_writer_clear_null :: proc(writer: ^UnsafeRowWriter, field_idx: u32) {
    word_idx := field_idx / 64
    bit_idx := field_idx % 64
    
    word_ptr := transmute(^u64)&writer.buffer[word_idx * 8]
    word_ptr^ &= ~(u64(1) << uint(bit_idx))
}

// Writes a boolean value into the fixed-width slot.
row_writer_write_boolean :: proc(writer: ^UnsafeRowWriter, field_idx: u32, value: bool) {
    row_writer_clear_null(writer, field_idx)
    slot_offset := writer.null_bitset_size + int(field_idx) * 8
    slot_ptr := transmute(^i64)&writer.buffer[slot_offset]
    slot_ptr^ = value ? 1 : 0
}

// Writes an i32 value into the fixed-width slot.
row_writer_write_int :: proc(writer: ^UnsafeRowWriter, field_idx: u32, value: i32) {
    row_writer_clear_null(writer, field_idx)
    slot_offset := writer.null_bitset_size + int(field_idx) * 8
    slot_ptr := transmute(^i64)&writer.buffer[slot_offset]
    slot_ptr^ = i64(value) // Cast to 64-bit integer as required by Spark's fixed-width slot
}

// Writes an i64 value into the fixed-width slot.
row_writer_write_long :: proc(writer: ^UnsafeRowWriter, field_idx: u32, value: i64) {
    row_writer_clear_null(writer, field_idx)
    slot_offset := writer.null_bitset_size + int(field_idx) * 8
    slot_ptr := transmute(^i64)&writer.buffer[slot_offset]
    slot_ptr^ = value
}

// Returns the UTF-8 byte length required to represent a Latin-1 byte slice.
latin1_to_utf8_size :: proc(s: []u8) -> int {
    size := 0
    for c in s {
        if c < 128 {
            size += 1
        } else {
            size += 2
        }
    }
    return size
}

// Translates Latin-1 bytes to UTF-8 and copies them into the destination buffer.
latin1_to_utf8_copy :: proc(dst: []u8, src: []u8) {
    dst_idx := 0
    for c in src {
        if c < 128 {
            dst[dst_idx] = c
            dst_idx += 1
        } else {
            dst[dst_idx] = 0xC0 | (c >> 6)
            dst[dst_idx + 1] = 0x80 | (c & 0x3F)
            dst_idx += 2
        }
    }
}

// Writes a string value (with encoding translation) into the variable-width section.
row_writer_write_string :: proc(writer: ^UnsafeRowWriter, field_idx: u32, value: []u8, encoding: u8) {
    row_writer_clear_null(writer, field_idx)
    length := len(value)
    if encoding == 2 { // LATIN1
        length = latin1_to_utf8_size(value)
    }
    offset := writer.current_var_offset
    
    // offset in upper 32-bits, length in lower 32-bits
    offset_and_len := (u64(offset) << 32) | u64(u32(length))
    slot_offset := writer.null_bitset_size + int(field_idx) * 8
    slot_ptr := transmute(^u64)&writer.buffer[slot_offset]
    slot_ptr^ = offset_and_len
    
    // Copy/translate string bytes if not empty and space is available
    if length > 0 && offset + length <= len(writer.buffer) {
        if encoding == 2 { // LATIN1
            latin1_to_utf8_copy(writer.buffer[offset : offset + length], value)
        } else {
            mem.copy(&writer.buffer[offset], raw_data(value), length)
        }
    }
    
    // Advance variable width offset with 8-byte alignment padding
    padded_len := (length + 7) & ~int(7)
    writer.current_var_offset += padded_len
}

// Writes a large decimal (precision > 18) by serializing the unscaled i128 value
// as a big-endian two's-complement byte array in the variable-length section.
row_writer_write_decimal_large :: proc(writer: ^UnsafeRowWriter, field_idx: u32, value: i128) {
    row_writer_clear_null(writer, field_idx)
    
    // Temp space for serialization
    temp_buf: [16]u8
    length := i128_to_biginteger_bytes(value, temp_buf[:])
    
    offset := writer.current_var_offset
    offset_and_len := (u64(offset) << 32) | u64(u32(length))
    slot_offset := writer.null_bitset_size + int(field_idx) * 8
    slot_ptr := transmute(^u64)&writer.buffer[slot_offset]
    slot_ptr^ = offset_and_len
    
    if length > 0 && offset + length <= len(writer.buffer) {
        mem.copy(&writer.buffer[offset], &temp_buf[0], length)
    }
    
    padded_len := (length + 7) & ~int(7)
    writer.current_var_offset += padded_len
}

// Returns the final size of the written UnsafeRow.
row_writer_get_size :: proc(writer: ^UnsafeRowWriter) -> int {
    return writer.current_var_offset
}
