package writer

import "core:mem"
import bp "../blueprint"
import "../engine"

// Helper to get the correct output row buffer depending on whether batching is active.
get_row_buffer :: proc(eng: ^engine.EngineInstance) -> []u8 {
    if eng.is_batching {
        return eng.batch_row_buffer[eng.batch_write_offset:]
    }
    return eng.row_buffer
}

// Handles null/corrupt record field updates for a row.
//
// Parameters:
//   eng: Pointer to the active EngineInstance.
//   record: The raw record slice.
//   record_corrupt: Indication of whether the parsed record was malformed.
//   writer: Pointer to the UnsafeRowWriter.
//
// Returns:
//   should_emit: True if the record should be emitted, false if dropped.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
handle_corrupt_record_fields :: proc(
    eng: ^engine.EngineInstance,
    record: []u8,
    record_corrupt: bool,
    writer: ^UnsafeRowWriter,
) -> (should_emit: bool) {
    if record_corrupt {
        if eng.config.mode == .DropMalformed do return false
        if eng.config.corrupt_field_idx >= 0 {
            row_writer_write_string(writer, u32(eng.config.corrupt_field_idx), record, u8(eng.config.encoding))
        }
    } else {
        if eng.config.corrupt_field_idx >= 0 {
            row_writer_write_null(writer, u32(eng.config.corrupt_field_idx))
        }
    }
    return true
}

// Writes a corrupt row representation containing the raw record bytes.
//
// Parameters:
//   eng: Pointer to the active EngineInstance.
//   record: The raw record slice.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
write_corrupt_row :: proc(eng: ^engine.EngineInstance, record: []u8) {
    row_buf := get_row_buffer(eng)
    writer: UnsafeRowWriter
    row_writer_init(&writer, row_buf, eng.blueprint.field_count, eng)
    
    for i in 0..<eng.blueprint.field_count {
        if i32(i) != eng.config.corrupt_field_idx {
            row_writer_write_null(&writer, i)
        }
    }
    
    if eng.config.corrupt_field_idx >= 0 {
        row_writer_write_string(&writer, u32(eng.config.corrupt_field_idx), record, u8(eng.config.encoding))
    }
    commit_output_slot(eng, row_buf, &writer)
}

// Writes a header record row to the output buffer.
//
// Parameters:
//   eng: Pointer to the active EngineInstance.
//   record: The raw header record slice.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
write_header_row :: proc(eng: ^engine.EngineInstance, record: []u8) {
    row_buf := get_row_buffer(eng)
    writer: UnsafeRowWriter
    row_writer_init(&writer, row_buf, eng.blueprint.field_count, eng)
    
    for i in 0..<eng.blueprint.field_count {
        row_writer_write_null(&writer, i)
    }
    
    if eng.config.record_type_col_idx >= 0 && eng.config.header_indicator != 0 {
        buf: [1]u8
        buf[0] = eng.config.header_indicator
        row_writer_write_string(&writer, u32(eng.config.record_type_col_idx), buf[:], u8(eng.config.encoding))
    }
    
    if eng.has_header_bp && eng.config.header_field_idx >= 0 {
        write_nested_struct(eng, record, eng.header_blueprint, &writer, u32(eng.config.header_field_idx))
    }
    commit_output_slot(eng, row_buf, &writer)
}

// Writes a trailer record row to the output buffer.
//
// Parameters:
//   eng: Pointer to the active EngineInstance.
//   record: The raw trailer record slice.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
write_trailer_row :: proc(eng: ^engine.EngineInstance, record: []u8) {
    row_buf := get_row_buffer(eng)
    writer: UnsafeRowWriter
    row_writer_init(&writer, row_buf, eng.blueprint.field_count, eng)
    
    for i in 0..<eng.blueprint.field_count {
        row_writer_write_null(&writer, i)
    }
    
    if eng.config.record_type_col_idx >= 0 && eng.config.trailer_indicator != 0 {
        buf: [1]u8
        buf[0] = eng.config.trailer_indicator
        row_writer_write_string(&writer, u32(eng.config.record_type_col_idx), buf[:], u8(eng.config.encoding))
    }
    
    if eng.has_trailer_bp && eng.config.trailer_field_idx >= 0 {
        write_nested_struct(eng, record, eng.trailer_blueprint, &writer, u32(eng.config.trailer_field_idx))
    }
    commit_output_slot(eng, row_buf, &writer)
}
