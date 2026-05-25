package writer

import "core:mem"
import bp "../blueprint"
import "../engine"

// Selects the output buffer slice the next row should be built into: when batching
// (fixate_next_rows), the batch buffer at the current write offset; otherwise the
// single-row buffer.
//
// Parameters:
//   eng: Pointer to the active EngineInstance.
//
// Returns:
//   The byte slice to use as the current row's output buffer.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory; it returns a subslice of an
//   engine-owned buffer.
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
            row_writer_write_string(writer, u32(eng.config.corrupt_field_idx), clamp_corrupt(eng, record), u8(eng.config.encoding))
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

    // A malformed/short fixed-width record nulls EVERY field except the corrupt-record column.
    // In fixed-width framing, a record that fails bounds validation can't be trusted to have
    // reliable field boundaries (a "present" leading field may be a truncation), so we do NOT
    // salvage leading fields (unlike Spark CSV PERMISSIVE). The raw bytes go to _corrupt_record.
    for i in 0..<eng.blueprint.field_count {
        if i32(i) != eng.config.corrupt_field_idx {
            row_writer_write_null(&writer, i)
        }
    }

    if eng.config.corrupt_field_idx >= 0 {
        row_writer_write_string(&writer, u32(eng.config.corrupt_field_idx), clamp_corrupt(eng, record), u8(eng.config.encoding))
    }
    commit_output_slot(eng, row_buf, &writer)
}

// clamp_corrupt bounds the raw record bytes written to the _corrupt_record column to
// engine.max_corrupt_raw, which is sized at init from the known record length. This guarantees
// the emitted row stays within the reserved row-buffer space (see calculate_corrupt_reserve),
// so the writer never needs to grow — the only case this truncates is a pathological delimited
// over-long line (no delimiter within the decode buffer), whose corrupt capture is best-effort.
@(private="file")
clamp_corrupt :: #force_inline proc(eng: ^engine.EngineInstance, record: []u8) -> []u8 {
    if eng.max_corrupt_raw > 0 && len(record) > eng.max_corrupt_raw {
        return record[:eng.max_corrupt_raw]
    }
    return record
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

    // Null only the fields this record type does NOT populate. The typed writers rely on
    // the init-zeroed bitset (they no longer clear per-field), so a populated field must
    // never be pre-nulled — doing so would leave it marked null after its value write.
    write_rt := eng.config.record_type_col_idx >= 0 && eng.config.header_indicator != 0
    write_hdr := eng.has_header_bp && eng.config.header_field_idx >= 0
    for i in 0..<eng.blueprint.field_count {
        if write_rt && i32(i) == eng.config.record_type_col_idx do continue
        if write_hdr && i32(i) == eng.config.header_field_idx do continue
        row_writer_write_null(&writer, i)
    }

    if write_rt {
        buf: [1]u8
        buf[0] = eng.config.header_indicator
        row_writer_write_string(&writer, u32(eng.config.record_type_col_idx), buf[:], u8(eng.config.encoding))
    }

    if write_hdr {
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

    // Null only the fields this record type does NOT populate (see write_header_row).
    write_rt := eng.config.record_type_col_idx >= 0 && eng.config.trailer_indicator != 0
    write_trl := eng.has_trailer_bp && eng.config.trailer_field_idx >= 0
    for i in 0..<eng.blueprint.field_count {
        if write_rt && i32(i) == eng.config.record_type_col_idx do continue
        if write_trl && i32(i) == eng.config.trailer_field_idx do continue
        row_writer_write_null(&writer, i)
    }

    if write_rt {
        buf: [1]u8
        buf[0] = eng.config.trailer_indicator
        row_writer_write_string(&writer, u32(eng.config.record_type_col_idx), buf[:], u8(eng.config.encoding))
    }

    if write_trl {
        write_nested_struct(eng, record, eng.trailer_blueprint, &writer, u32(eng.config.trailer_field_idx))
    }
    commit_output_slot(eng, row_buf, &writer)
}
