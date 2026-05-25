package writer

import "core:mem"

import "../engine"
import "../decimal"

// Represents a writer for generating Spark unsafe off-heap rows.
//
// Fields:
//   buffer: The underlying byte buffer where the row is built.
//   field_count: Total fields in the schema.
//   null_bitset_size: Size in bytes of the null bitset section.
//   current_var_offset: Offset in buffer where variable-width field data starts.
//   engine: Optional engine instance pointer for resizing/allocation.
UnsafeRowWriter :: struct {
    buffer:             []u8,
    field_count:        u32,
    null_bitset_size:   int,
    current_var_offset: int,
    engine:             ^engine.EngineInstance,
}

// Initializes an UnsafeRowWriter with target buffer and field count.
//
// Parameters:
//   writer: The UnsafeRowWriter to initialize.
//   buffer: The target byte buffer.
//   field_count: Number of fields in the row schema.
//   eng: Optional pointer to the EngineInstance.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
row_writer_init :: proc(writer: ^UnsafeRowWriter, buffer: []u8, field_count: u32, eng: ^engine.EngineInstance = nil) {
    writer.buffer = buffer
    writer.field_count = field_count
    writer.engine = eng
    
    if eng != nil && eng.blueprint.field_count == field_count {
        writer.null_bitset_size = eng.null_bitset_size
        writer.current_var_offset = eng.initial_var_offset
    } else {
        writer.null_bitset_size = int((field_count + 63) / 64) * 8
        writer.current_var_offset = writer.null_bitset_size + int(field_count) * 8
    }
    
    if len(buffer) > 0 && writer.null_bitset_size > 0 {
        mem.zero(raw_data(buffer), min(len(buffer), writer.null_bitset_size))
    }
}

// row_writer_init_precomputed initializes a writer when the caller already knows the
// schema-invariant null_bitset_size and initial_var_offset (precomputed on the Struct
// ParseInstruction at schedule-build time). Identical effect to row_writer_init — same
// bitset zero — but without the per-call ((field_count+63)/64)*8 divide/multiply that
// nested structs pay because they miss row_writer_init's blueprint-field_count fast path.
row_writer_init_precomputed :: #force_inline proc(
    writer: ^UnsafeRowWriter,
    buffer: []u8,
    field_count: u32,
    null_bitset_size: int,
    initial_var_offset: int,
    eng: ^engine.EngineInstance,
) {
    writer.buffer = buffer
    writer.field_count = field_count
    writer.engine = eng
    writer.null_bitset_size = null_bitset_size
    writer.current_var_offset = initial_var_offset

    if len(buffer) > 0 && null_bitset_size > 0 {
        mem.zero(raw_data(buffer), min(len(buffer), null_bitset_size))
    }
}

// INVARIANT (null bitset): row_writer_init zeros the entire null bitset above, and every
// field in a row is written exactly once — either a value OR a null, never both. So the
// typed row_writer_write_* procs do NOT clear the null bit: it is already 0 from init.
// Only row_writer_write_null ever *sets* a bit. This removes a per-field read-modify-write
// on a hot cache line (measurable at 100+ columns/row) and the write-after-write hazard it
// created between adjacent same-word field writes. Every UnsafeRowWriter is created through
// row_writer_init (and nested arrays through write_nested_array_init, which also zeros its
// bitset), so the invariant holds on every write path.

// Sets the null bit for the given field index and zeros its slot.
//
// Parameters:
//   writer: UnsafeRowWriter pointer.
//   field_idx: The field index to set to null.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
row_writer_write_null :: #force_inline proc(writer: ^UnsafeRowWriter, field_idx: u32) {
    word_idx := field_idx / 64
    bit_idx := field_idx % 64
    word_ptr := transmute(^u64)&writer.buffer[word_idx * 8]
    word_ptr^ |= (u64(1) << uint(bit_idx))
    
    slot_offset := writer.null_bitset_size + int(field_idx) * 8
    slot_ptr := transmute(^u64)&writer.buffer[slot_offset]
    slot_ptr^ = 0
}

// Clears the null bit for the given field index.
//
// Parameters:
//   writer: UnsafeRowWriter pointer.
//   field_idx: The field index to clear the null bit for.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
row_writer_clear_null :: proc(writer: ^UnsafeRowWriter, field_idx: u32) {
    word_idx := field_idx / 64
    bit_idx := field_idx % 64
    word_ptr := transmute(^u64)&writer.buffer[word_idx * 8]
    word_ptr^ &= ~(u64(1) << uint(bit_idx))
}

// Writes a boolean value at the given field index in the row.
//
// Parameters:
//   writer: UnsafeRowWriter pointer.
//   field_idx: The field index to write to.
//   value: The boolean value to write.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
row_writer_write_boolean :: #force_inline proc(writer: ^UnsafeRowWriter, field_idx: u32, value: bool) {
    slot_offset := writer.null_bitset_size + int(field_idx) * 8
    slot_ptr := transmute(^i64)&writer.buffer[slot_offset]
    slot_ptr^ = value ? 1 : 0
}

// Writes a 32-bit signed integer value at the given field index in the row.
//
// Parameters:
//   writer: UnsafeRowWriter pointer.
//   field_idx: The field index to write to.
//   value: The integer value to write.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
row_writer_write_int :: #force_inline proc(writer: ^UnsafeRowWriter, field_idx: u32, value: i32) {
    slot_offset := writer.null_bitset_size + int(field_idx) * 8
    slot_ptr := transmute(^i64)&writer.buffer[slot_offset]
    slot_ptr^ = i64(value)
}

// Writes a 64-bit signed integer value at the given field index in the row.
//
// Parameters:
//   writer: UnsafeRowWriter pointer.
//   field_idx: The field index to write to.
//   value: The long value to write.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
row_writer_write_long :: #force_inline proc(writer: ^UnsafeRowWriter, field_idx: u32, value: i64) {
    slot_offset := writer.null_bitset_size + int(field_idx) * 8
    slot_ptr := transmute(^i64)&writer.buffer[slot_offset]
    slot_ptr^ = value
}

// Writes a 16-bit signed integer value at the given field index in the row.
//
// Parameters:
//   writer: UnsafeRowWriter pointer.
//   field_idx: The field index to write to.
//   value: The short value to write.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
row_writer_write_short :: #force_inline proc(writer: ^UnsafeRowWriter, field_idx: u32, value: i16) {
    slot_offset := writer.null_bitset_size + int(field_idx) * 8
    slot_ptr := transmute(^i64)&writer.buffer[slot_offset]
    slot_ptr^ = i64(value)
}

// Writes an 8-bit unsigned integer value at the given field index in the row.
//
// Parameters:
//   writer: UnsafeRowWriter pointer.
//   field_idx: The field index to write to.
//   value: The byte value to write.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
row_writer_write_byte :: #force_inline proc(writer: ^UnsafeRowWriter, field_idx: u32, value: u8) {
    slot_offset := writer.null_bitset_size + int(field_idx) * 8
    slot_ptr := transmute(^i64)&writer.buffer[slot_offset]
    slot_ptr^ = i64(value)
}

// Writes a 32-bit floating point value at the given field index in the row.
//
// Parameters:
//   writer: UnsafeRowWriter pointer.
//   field_idx: The field index to write to.
//   value: The float value to write.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
row_writer_write_float :: #force_inline proc(writer: ^UnsafeRowWriter, field_idx: u32, value: f32) {
    slot_offset := writer.null_bitset_size + int(field_idx) * 8
    slot_ptr := transmute(^i64)&writer.buffer[slot_offset]
    bits := transmute(u32)value
    slot_ptr^ = i64(bits)
}

// Writes a 64-bit floating point value at the given field index in the row.
//
// Parameters:
//   writer: UnsafeRowWriter pointer.
//   field_idx: The field index to write to.
//   value: The double value to write.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
row_writer_write_double :: #force_inline proc(writer: ^UnsafeRowWriter, field_idx: u32, value: f64) {
    slot_offset := writer.null_bitset_size + int(field_idx) * 8
    slot_ptr := transmute(^f64)&writer.buffer[slot_offset]
    slot_ptr^ = value
}

// Computes the size in UTF-8 bytes required to hold a Latin1 encoded string.
//
// Parameters:
//   s: The Latin1 input byte slice.
//
// Returns:
//   size: The size in bytes for the equivalent UTF-8 representation.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
latin1_to_utf8_size :: proc(s: []u8) -> int {
    size := 0
    for c in s {
        size += (c < 128) ? 1 : 2
    }
    return size
}

// Transcodes a Latin1 encoded source slice into a UTF-8 destination slice.
//
// Parameters:
//   dst: The pre-allocated destination buffer.
//   src: The source Latin1 byte slice.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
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

// Ensures that the writer's buffer has the required capacity, resizing if necessary.
//
// Parameters:
//   writer: UnsafeRowWriter pointer.
//   needed: Additional bytes needed.
//
// Returns:
//   ok: True if capacity is available or buffer was successfully resized.
//
// Allocator behavior:
//   Allocates a larger byte buffer using the engine's allocator and copies contents
//   if capacity is exceeded. The old buffer is left for its original owner to manage.
row_writer_ensure_capacity :: proc(writer: ^UnsafeRowWriter, needed: int) -> bool {
    needed_len := writer.current_var_offset + needed
    if needed_len <= len(writer.buffer) do return true
    
    eng := writer.engine
    if eng != nil && raw_data(writer.buffer) == raw_data(eng.row_buffer) {
        current_cap := len(eng.row_buffer)
        new_cap := max(2 * current_cap, needed_len)
        new_buf, err := mem.alloc_bytes(new_cap, 8, eng.allocator)
        if err != nil {
            eng.error_flagged = true
            return false
        }
        mem.copy(raw_data(new_buf), raw_data(eng.row_buffer), writer.current_var_offset)
        eng.row_buffer = new_buf
        writer.buffer = new_buf
        return true
    }
    if eng != nil do eng.error_flagged = true
    return false
}

// Writes a string value at the given field index in the row.
//
// Parameters:
//   writer: UnsafeRowWriter pointer.
//   field_idx: The field index to write to.
//   value: The raw string bytes.
//   encoding: Encoding type identifier.
//
// Allocator behavior:
//   May allocate dynamic memory via row_writer_ensure_capacity.
// row_writer_write_string is #force_inline over the common fast path — encoding != 2 (no
// Latin1 expansion) and the string already fits without a buffer grow — so the slot-write +
// mem.copy fold into the caller (parse_field_flat / nested struct writers, ~30 nested string
// writes per record) and the per-call frame prologue/epilogue + vzeroupper AVX-SSE transition
// (>50% of this small proc's self-time in the annotate) disappear. The Latin1-transcode and
// buffer-grow paths are out-of-line in row_writer_write_string_slow; behavior is identical.
row_writer_write_string :: #force_inline proc(writer: ^UnsafeRowWriter, field_idx: u32, value: []u8, encoding: u8) {
    length := len(value)
    // Fast path: no Latin1 expansion and the bytes already fit (no grow). encoding is a
    // run-invariant config value, so the compiler hoists this branch in the inlined caller.
    if encoding != 2 && writer.current_var_offset + length <= len(writer.buffer) {
        offset := writer.current_var_offset
        slot_offset := writer.null_bitset_size + int(field_idx) * 8
        (transmute(^u64)&writer.buffer[slot_offset])^ = (u64(offset) << 32) | u64(u32(length))
        if length > 0 {
            mem.copy(&writer.buffer[offset], raw_data(value), length)
        }
        writer.current_var_offset += (length + 7) & ~int(7)
        return
    }
    row_writer_write_string_slow(writer, field_idx, value, encoding)
}

// row_writer_write_string_slow is the out-of-line tail of row_writer_write_string: Latin1
// (encoding==2) transcode and/or the buffer-grow path. Identical semantics to the original
// proc — computes the UTF-8 length for Latin1, ensures capacity (writing null on grow
// failure), writes the slot, and copies/transcodes the payload.
@(private="file")
row_writer_write_string_slow :: #force_no_inline proc(writer: ^UnsafeRowWriter, field_idx: u32, value: []u8, encoding: u8) {
    length := len(value)
    if encoding == 2 do length = latin1_to_utf8_size(value)

    if !row_writer_ensure_capacity(writer, length) {
        row_writer_write_null(writer, field_idx)
        return
    }

    offset := writer.current_var_offset
    slot_offset := writer.null_bitset_size + int(field_idx) * 8
    (transmute(^u64)&writer.buffer[slot_offset])^ = (u64(offset) << 32) | u64(u32(length))

    if length > 0 {
        if encoding == 2 {
            latin1_to_utf8_copy(writer.buffer[offset : offset + length], value)
        } else {
            mem.copy(&writer.buffer[offset], raw_data(value), length)
        }
    }
    writer.current_var_offset += (length + 7) & ~int(7)
}

// Writes a large 128-bit decimal value at the given field index.
//
// Parameters:
//   writer: UnsafeRowWriter pointer.
//   field_idx: The field index to write to.
//   value: The 128-bit decimal value.
//
// Allocator behavior:
//   May allocate dynamic memory via row_writer_ensure_capacity.
row_writer_write_decimal_large :: proc(writer: ^UnsafeRowWriter, field_idx: u32, value: i128) {
    temp_buf: [16]u8
    length := decimal.i128_to_biginteger_bytes(value, temp_buf[:])
    
    if !row_writer_ensure_capacity(writer, length) {
        row_writer_write_null(writer, field_idx)
        return
    }
    
    offset := writer.current_var_offset
    slot_offset := writer.null_bitset_size + int(field_idx) * 8
    (transmute(^u64)&writer.buffer[slot_offset])^ = (u64(offset) << 32) | u64(u32(length))
    
    if length > 0 {
        mem.copy(&writer.buffer[offset], &temp_buf[0], length)
    }
    writer.current_var_offset += (length + 7) & ~int(7)
}

// Returns the total formatted row size in bytes.
//
// Parameters:
//   writer: UnsafeRowWriter pointer.
//
// Returns:
//   size: Total bytes written.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
row_writer_get_size :: proc(writer: ^UnsafeRowWriter) -> int {
    return writer.current_var_offset
}
