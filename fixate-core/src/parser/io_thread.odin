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
// If the unread data wraps around the end of Ring Buffer 1, this procedure copies the two parts of
// the wrapped unread data contiguously into engine's pre-allocated `rb1_temp_buf` and passes it to zlib.
// Otherwise, it passes a direct pointer to Ring Buffer 1's contiguous memory block.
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
    
    if read_idx + int(unread) > int(engine.rb1_header.capacity) {
        // Wrap-around case: copy parts to contiguous temp buffer
        part1_len := int(engine.rb1_header.capacity) - read_idx
        part2_len := int(unread) - part1_len
        
        mem.copy(&engine.rb1_temp_buf[0], transmute(rawptr)(uintptr(engine.rb1_data_ptr) + uintptr(read_idx)), part1_len)
        mem.copy(&engine.rb1_temp_buf[part1_len], engine.rb1_data_ptr, part2_len)
        
        dec.stream.next_in = raw_data(engine.rb1_temp_buf)
        dec.stream.avail_in = u32(unread)
        chunk_len^ = int(unread)
    } else {
        // Normal contiguous case
        dec.stream.next_in = transmute([^]u8)(uintptr(engine.rb1_data_ptr) + uintptr(read_idx))
        dec.stream.avail_in = u32(unread)
        chunk_len^ = int(unread)
    }
    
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
        engine.error_flagged = true
        return false
    }
    return true
}
