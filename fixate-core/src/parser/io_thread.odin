package parser

import "core:c"
import "core:mem"
import "core:sync"
import "base:intrinsics"

import bp "../blueprint"
import rb "../ring_buffer"
import zb "../zlib"
import "../engine"

// io_thread_setup_stream_inputs sets up input pointers and lengths for the zlib decompressor stream.
//
// It passes zlib a direct pointer into Ring Buffer 1's contiguous memory block, capping avail_in
// at the bytes remaining before the ring boundary. When the unread span wraps, the tail past the
// boundary is consumed on the next call once read_idx wraps to 0 — so no copy is ever made.
// No dynamic memory allocations are made by this procedure.
//
// Parameters:
// - engine: Pointer to the active EngineInstance.
// - dec: Pointer to the zlib Decompressor wrapper.
// - unread: The number of unread bytes in Ring Buffer 1.
// - chunk_len: Output pointer for the number of input bytes passed to the decompressor in this step.
//
// Returns:
// - curr_read_ptr: The atomic snapshot of Ring Buffer 1's read pointer.
io_thread_setup_stream_inputs :: proc(
    engine: ^engine.EngineInstance,
    dec: ^zb.Decompressor,
    unread: i64,
    chunk_len: ^int,
) -> (curr_read_ptr: i64) {
    curr_read_ptr = intrinsics.atomic_load_explicit(&engine.rb1_header.read_ptr, .Acquire)
    read_idx := int(curr_read_ptr % engine.rb1_header.capacity)

    // Feed zlib only the contiguous span from read_idx up to the ring boundary; never
    // copy into a temp buffer. inflate consumes input into its internal state greedily
    // (even when the output buffer is the limiter), so when the unread span wraps, the
    // tail past the boundary is picked up on the next call once read_idx wraps to 0.
    //
    // The previous wrap path copied the ENTIRE unread span (up to rb1_size) into
    // rb1_temp_buf on every inflate step, while inflate only consumed enough input to
    // fill the ~1 MB output buffer (~tens of KB at typical compression ratios). That
    // produced a ~hundreds-fold memcpy amplification on the wrapped region and dominated
    // CPU (44% in a perf capture). Feeding the contiguous span directly removes it.
    contiguous := int(engine.rb1_header.capacity) - read_idx
    chunk := int(unread)
    if chunk > contiguous do chunk = contiguous

    dec.stream.next_in = transmute([^]u8)(uintptr(engine.rb1_data_ptr) + uintptr(read_idx))
    dec.stream.avail_in = u32(chunk)
    chunk_len^ = chunk

    return curr_read_ptr
}

// io_thread_inflate_and_post_progress invokes zlib inflate on the stream, updates read_ptr/space semaphores,
// and checks if we made no progress at EOF to avoid a busy-loop hang.
// No dynamic memory allocations are made by this procedure.
//
// Parameters:
// - engine: Pointer to the active EngineInstance.
// - dec: Pointer to the zlib Decompressor wrapper.
// - chunk_len: Number of input bytes provided to the decompressor in this step.
// - avail_out: Remaining output space in the decompression buffer.
// - curr_read_ptr: The atomic snapshot of the read pointer prior to decompressing.
// - local_write_offset: Output pointer to the write offset in the decompression buffer.
//
// Returns:
// - ok: True if inflation proceeded successfully, false on fatal inflate error or EOF deadlock detection.
io_thread_inflate_and_post_progress :: proc(
    engine: ^engine.EngineInstance,
    dec: ^zb.Decompressor,
    chunk_len: int,
    avail_out: int,
    curr_read_ptr: i64,
    local_write_offset: ^int,
) -> bool {
    if dec.stream_end {
        zb.decompressor_reset(dec)
    }
    
    res := zb.inflate(&dec.stream, zb.Z_NO_FLUSH)
    consumed := chunk_len - int(dec.stream.avail_in)
    produced := avail_out - int(dec.stream.avail_out)
    
    if consumed > 0 {
        intrinsics.atomic_store_explicit(&engine.rb1_header.read_ptr, curr_read_ptr + i64(consumed), .Release)
        sync.sema_post(&engine.rb1_space_sem)
    }
    local_write_offset^ += produced
    engine.uncompressed_bytes += i64(produced)

    if res == zb.Z_STREAM_END {
        dec.stream_end = true
    } else if res != zb.Z_OK && res != zb.Z_BUF_ERROR {
        engine.error_flagged = true
        return false
    }
    
    if consumed == 0 && produced == 0 && engine.eof_signaled {
        // No progress can be made, discard remaining input bytes to avoid infinite loop
        write_ptr := intrinsics.atomic_load_explicit(&engine.rb1_header.write_ptr, .Acquire)
        intrinsics.atomic_store_explicit(&engine.rb1_header.read_ptr, write_ptr, .Release)
        sync.sema_post(&engine.rb1_space_sem)
    }
    
    return true
}

// io_thread_decompress_chunk pulls the unread RB1 bytes through the zlib decompressor into
// local_buf, advancing local_write_offset by the produced output. It wires up the stream
// inputs (handling RB1 wrap-around) via io_thread_setup_stream_inputs and runs the inflate
// step via io_thread_inflate_and_post_progress. A no-op (returns true) when RB1 is empty.
// No dynamic memory allocations are made by this procedure.
//
// Parameters:
// - engine: Pointer to the active EngineInstance.
// - dec: Pointer to the zlib Decompressor wrapper.
// - local_buf: The decode output buffer.
// - local_write_offset: In/out write cursor into local_buf.
//
// Returns:
// - ok: False when the output buffer is full or inflation hit a fatal error; true otherwise.
io_thread_decompress_chunk :: proc(
    engine: ^engine.EngineInstance,
    dec: ^zb.Decompressor,
    local_buf: []u8, 
    local_write_offset: ^int,
) -> (ok: bool) {
    unread := rb.rb1_unread_data(engine.rb1_header)
    if unread == 0 do return true
    
    avail_out := len(local_buf) - local_write_offset^
    if avail_out == 0 do return false 
    
    chunk_len: int
    curr_read_ptr := io_thread_setup_stream_inputs(engine, dec, unread, &chunk_len)
    
    dec.stream.next_out = transmute([^]u8)&local_buf[local_write_offset^]
    dec.stream.avail_out = u32(avail_out)
    
    return io_thread_inflate_and_post_progress(engine, dec, chunk_len, avail_out, curr_read_ptr, local_write_offset)
}

// io_thread_copy_chunk is the plaintext counterpart to io_thread_decompress_chunk:
// when the input is not compressed, the bytes already sitting in Ring Buffer 1 are the
// records themselves, so they are copied verbatim into local_buf instead of inflated.
// Handles the RB1 wrap-around (the unread span may straddle the ring boundary), advances
// the read pointer, and posts the space semaphore exactly like the inflate path.
// No dynamic memory allocations are made by this procedure.
io_thread_copy_chunk :: proc(
    engine: ^engine.EngineInstance,
    local_buf: []u8,
    local_write_offset: ^int,
) -> (ok: bool) {
    unread := rb.rb1_unread_data(engine.rb1_header)
    if unread == 0 do return true

    avail_out := len(local_buf) - local_write_offset^
    if avail_out == 0 do return false

    to_copy := int(unread)
    if to_copy > avail_out do to_copy = avail_out

    curr_read_ptr := intrinsics.atomic_load_explicit(&engine.rb1_header.read_ptr, .Acquire)
    read_idx := int(curr_read_ptr % engine.rb1_header.capacity)
    capacity := int(engine.rb1_header.capacity)
    dst := &local_buf[local_write_offset^]

    if read_idx + to_copy > capacity {
        // Wrap-around: copy the tail of the ring, then the head.
        part1_len := capacity - read_idx
        mem.copy(dst, transmute(rawptr)(uintptr(engine.rb1_data_ptr) + uintptr(read_idx)), part1_len)
        mem.copy(&local_buf[local_write_offset^ + part1_len], engine.rb1_data_ptr, to_copy - part1_len)
    } else {
        mem.copy(dst, transmute(rawptr)(uintptr(engine.rb1_data_ptr) + uintptr(read_idx)), to_copy)
    }

    intrinsics.atomic_store_explicit(&engine.rb1_header.read_ptr, curr_read_ptr + i64(to_copy), .Release)
    sync.sema_post(&engine.rb1_space_sem)
    local_write_offset^ += to_copy
    engine.uncompressed_bytes += i64(to_copy)
    return true
}

// io_thread_handle_eof flushes whatever remains in the decode buffer at end-of-stream. In
// delimited mode (record_length == 0) the trailing unterminated bytes are parsed as a final
// record; in fixed-width mode a leftover partial record is routed through the malformed-record
// handler. No dynamic memory allocations are made by this procedure.
//
// Parameters:
// - engine: Pointer to the active EngineInstance.
// - local_buf: The decode output buffer.
// - local_read_offset: Read cursor into local_buf.
// - local_write_offset: Write cursor into local_buf (end of valid data).
io_thread_handle_eof :: proc(
    engine: ^engine.EngineInstance,
    local_buf: []u8,
    local_read_offset, local_write_offset: int,
) {
    if engine.config.record_length == 0 {
        remaining := local_write_offset - local_read_offset
        if remaining > 0 {
            parse_remaining_as_record(engine, local_buf[local_read_offset:local_write_offset])
        }
    } else {
        remaining := local_write_offset - local_read_offset
        if remaining > 0 {
            handle_malformed_record(engine, local_buf[local_read_offset:local_write_offset])
        }
    }
}

// io_thread_ensure_buffer_space compacts the decode buffer before the next fill: any
// unconsumed bytes are moved to the front and the read/write cursors reset, reclaiming the
// already-parsed prefix. If the buffer is still completely full afterward, the engine is
// flagged with an error (a single record exceeds the decode buffer). No dynamic memory
// allocations are made by this procedure.
//
// Parameters:
// - engine: Pointer to the active EngineInstance.
// - local_buf: The decode output buffer.
// - read_offset: In/out read cursor (reset to 0 after compaction).
// - write_offset: In/out write cursor (reduced by the reclaimed prefix).
//
// Returns:
// - ok: False if the buffer has no free space after compaction (error flagged), true otherwise.
io_thread_ensure_buffer_space :: proc(
    engine: ^engine.EngineInstance,
    local_buf: []u8,
    read_offset: ^int,
    write_offset: ^int,
) -> (ok: bool) {
    if read_offset^ > 0 {
        remaining := write_offset^ - read_offset^
        if remaining > 0 {
            mem.copy(&local_buf[0], &local_buf[read_offset^], remaining)
        }
        read_offset^ = 0
        write_offset^ = remaining
    }
    
    avail_out := len(local_buf) - write_offset^
    if avail_out == 0 {
        // E2/BUG-004: the buffer is completely full after compaction, so a single record
        // exceeds the decode buffer. This is NOT unconditionally fatal — honor the parse
        // mode. In fixed-width mode the record can still be sliced normally, so only the
        // delimited case (no record boundary buffered) reaches here as "oversize".
        if engine.config.record_length != 0 {
            // Fixed-width: a full buffer always contains at least one complete record,
            // so this state is genuinely unexpected — keep the hard error.
            engine.error_flagged = true
            return false
        }
        // Delimited oversize record. Route the buffered prefix through the mode-aware
        // malformed handler (FAILFAST -> error, PERMISSIVE -> corrupt row, DROPMALFORMED
        // -> drop), then discard the buffered partial record and enter drain mode so the
        // record's remaining bytes (up to its next delimiter) are skipped.
        handle_malformed_record(engine, local_buf[:write_offset^])
        if engine.error_flagged do return false   // FAILFAST
        write_offset^ = 0
        read_offset^ = 0
        engine.draining_oversize = true
        return true
    }
    return true
}

// io_thread_drain_oversize discards buffered bytes belonging to an oversize record that
// has already been accounted for (see io_thread_ensure_buffer_space). It scans for the
// next delimiter; everything up to and including it is dropped, after which drain mode is
// cleared and normal parsing resumes. Returns true while still draining (delimiter not yet
// seen — caller should pull more input), false once the record boundary was consumed.
// No dynamic memory allocations are made by this procedure.
io_thread_drain_oversize :: proc(engine: ^engine.EngineInstance) -> (still_draining: bool) {
    span := engine.local_write_offset - engine.local_read_offset
    if span > 0 {
        slice_to_scan := engine.local_buf[engine.local_read_offset : engine.local_write_offset]
        idx := engine.dispatch.char_search(raw_data(slice_to_scan), engine.delimiter, len(slice_to_scan))
        if idx >= 0 {
            // Consume up to and including the delimiter; resume normal parsing.
            engine.local_read_offset += idx + 1
            engine.draining_oversize = false
            return false
        }
    }
    // No delimiter buffered yet: discard everything and keep draining.
    engine.local_read_offset = 0
    engine.local_write_offset = 0
    return true
}
