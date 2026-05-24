package writer

import "core:mem"

import "../engine"
import "../decimal"

// Represents a helper for writing elements into a Spark off-heap array format.
//
// Fields:
//   buffer: The underlying byte buffer where array data is written.
//   num_elements: Total elements expected in this array.
//   null_bitset_offset: Offset in buffer where null bitset begins.
//   fixed_section_offset: Offset in buffer where fixed-width elements begin.
//   current_var_offset: Offset in buffer where variable-width element data starts.
UnsafeArrayWriter :: struct {
    buffer:                 []u8,
    num_elements:           u32,
    null_bitset_offset:     int,
    fixed_section_offset:   int,
    current_var_offset:     int,
}

// Marks an element at the given index in the array as null in the null bitset.
//
// Parameters:
//   writer: UnsafeArrayWriter pointer.
//   idx: Index of the array element to mark as null.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
array_writer_write_null :: proc(writer: ^UnsafeArrayWriter, idx: u32) {
    word_idx := idx / 64
    bit_idx := idx % 64
    word_ptr := transmute(^u64)&writer.buffer[writer.null_bitset_offset + int(word_idx) * 8]
    word_ptr^ |= (u64(1) << uint(bit_idx))
}

// Writes a boolean value at the given index in the array.
//
// Parameters:
//   writer: UnsafeArrayWriter pointer.
//   idx: Index of the array element to write.
//   value: The boolean value to write.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
array_writer_write_boolean :: proc(writer: ^UnsafeArrayWriter, idx: u32, value: bool) {
    slot_offset := writer.fixed_section_offset + int(idx) * 1
    slot_ptr := transmute(^bool)&writer.buffer[slot_offset]
    slot_ptr^ = value
}

// Writes a 32-bit signed integer value at the given index in the array.
//
// Parameters:
//   writer: UnsafeArrayWriter pointer.
//   idx: Index of the array element to write.
//   value: The integer value to write.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
array_writer_write_int :: proc(writer: ^UnsafeArrayWriter, idx: u32, value: i32) {
    slot_offset := writer.fixed_section_offset + int(idx) * 4
    slot_ptr := transmute(^i32)&writer.buffer[slot_offset]
    slot_ptr^ = value
}

// Writes a 64-bit signed integer value at the given index in the array.
//
// Parameters:
//   writer: UnsafeArrayWriter pointer.
//   idx: Index of the array element to write.
//   value: The long value to write.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
array_writer_write_long :: proc(writer: ^UnsafeArrayWriter, idx: u32, value: i64) {
    slot_offset := writer.fixed_section_offset + int(idx) * 8
    slot_ptr := transmute(^i64)&writer.buffer[slot_offset]
    slot_ptr^ = value
}

// Writes a 16-bit signed integer value at the given index in the array.
//
// Parameters:
//   writer: UnsafeArrayWriter pointer.
//   idx: Index of the array element to write.
//   value: The short value to write.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
array_writer_write_short :: proc(writer: ^UnsafeArrayWriter, idx: u32, value: i16) {
    slot_offset := writer.fixed_section_offset + int(idx) * 2
    slot_ptr := transmute(^i16)&writer.buffer[slot_offset]
    slot_ptr^ = value
}

// Writes a 8-bit unsigned integer value at the given index in the array.
//
// Parameters:
//   writer: UnsafeArrayWriter pointer.
//   idx: Index of the array element to write.
//   value: The byte value to write.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
array_writer_write_byte :: proc(writer: ^UnsafeArrayWriter, idx: u32, value: u8) {
    slot_offset := writer.fixed_section_offset + int(idx) * 1
    slot_ptr := transmute(^u8)&writer.buffer[slot_offset]
    slot_ptr^ = value
}

// Writes a 32-bit floating point value at the given index in the array.
//
// Parameters:
//   writer: UnsafeArrayWriter pointer.
//   idx: Index of the array element to write.
//   value: The float value to write.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
array_writer_write_float :: proc(writer: ^UnsafeArrayWriter, idx: u32, value: f32) {
    slot_offset := writer.fixed_section_offset + int(idx) * 4
    slot_ptr := transmute(^f32)&writer.buffer[slot_offset]
    slot_ptr^ = value
}

// Writes a 64-bit floating point value at the given index in the array.
//
// Parameters:
//   writer: UnsafeArrayWriter pointer.
//   idx: Index of the array element to write.
//   value: The double value to write.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
array_writer_write_double :: proc(writer: ^UnsafeArrayWriter, idx: u32, value: f64) {
    slot_offset := writer.fixed_section_offset + int(idx) * 8
    slot_ptr := transmute(^f64)&writer.buffer[slot_offset]
    slot_ptr^ = value
}

// Writes a variable-width string value at the given index in the array.
//
// Parameters:
//   writer: UnsafeArrayWriter pointer.
//   idx: Index of the array element to write.
//   value: The byte slice representing the string.
//   encoding: The target encoding indicator (e.g. Latin1 to UTF-8 conversion if 2).
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
array_writer_write_string :: proc(writer: ^UnsafeArrayWriter, idx: u32, value: []u8, encoding: u8) {
    length := len(value)
    if encoding == 2 do length = latin1_to_utf8_size(value)
    offset := writer.current_var_offset
    
    offset_and_len := (u64(offset) << 32) | u64(u32(length))
    slot_offset := writer.fixed_section_offset + int(idx) * 8
    slot_ptr := transmute(^u64)&writer.buffer[slot_offset]
    slot_ptr^ = offset_and_len
    
    if length > 0 && offset + length <= len(writer.buffer) {
        if encoding == 2 {
            latin1_to_utf8_copy(writer.buffer[offset : offset + length], value)
        } else {
            mem.copy(&writer.buffer[offset], raw_data(value), length)
        }
    }
    writer.current_var_offset += (length + 7) & ~int(7)
}

// Writes a large 128-bit decimal value at the given index in the array.
//
// Parameters:
//   writer: UnsafeArrayWriter pointer.
//   idx: Index of the array element to write.
//   value: The 128-bit decimal value to write.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
array_writer_write_decimal_large :: proc(writer: ^UnsafeArrayWriter, idx: u32, value: i128) {
    temp_buf: [16]u8
    length := decimal.i128_to_biginteger_bytes(value, temp_buf[:])
    offset := writer.current_var_offset
    
    offset_and_len := (u64(offset) << 32) | u64(u32(length))
    slot_offset := writer.fixed_section_offset + int(idx) * 8
    slot_ptr := transmute(^u64)&writer.buffer[slot_offset]
    slot_ptr^ = offset_and_len
    
    if length > 0 && offset + length <= len(writer.buffer) {
        mem.copy(&writer.buffer[offset], &temp_buf[0], length)
    }
    writer.current_var_offset += (length + 7) & ~int(7)
}
