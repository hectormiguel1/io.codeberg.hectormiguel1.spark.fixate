package fixate

import "core:c"
import "core:mem"
import "core:sync"
import "core:time"

// parser_thread_decompress_chunk decompresses a single chunk of bytes from Ring Buffer 1
// into the engine's local decompression buffer.
parser_thread_decompress_chunk :: proc(
    engine: ^EngineInstance, 
    dec: ^Decompressor, 
    local_buf: []u8, 
    local_write_offset: ^int,
) -> (ok: bool) {
    unread := rb1_unread_data(engine.rb1_header)
    if unread == 0 {
        return true
    }
    
    avail_out := len(local_buf) - local_write_offset^
    if avail_out == 0 {
        return false 
    }
    
    read_idx := int(engine.rb1_header.read_ptr % engine.rb1_header.capacity)
    chunk_len := int(unread)
    if read_idx + chunk_len > int(engine.rb1_header.capacity) {
        chunk_len = int(engine.rb1_header.capacity) - read_idx
    }
    
    dec.stream.next_in = transmute([^]u8)(uintptr(engine.rb1_data_ptr) + uintptr(read_idx))
    dec.stream.avail_in = c.uint(chunk_len)
    
    dec.stream.next_out = transmute([^]u8)&local_buf[local_write_offset^]
    dec.stream.avail_out = c.uint(avail_out)
    
    if dec.stream_end {
        decompressor_reset(dec)
    }
    
    res := inflate(&dec.stream, Z_NO_FLUSH)
    
    consumed := chunk_len - int(dec.stream.avail_in)
    produced := avail_out - int(dec.stream.avail_out)
    
    engine.rb1_header.read_ptr += i64(consumed)
    local_write_offset^ += produced
    
    if res == Z_STREAM_END {
        dec.stream_end = true
    } else if res != Z_OK && res != Z_BUF_ERROR {
        engine.error_flagged = true
        return false
    }
    
    return true
}

// parser_thread_handle_eof processes any trailing record leftovers remaining in the local
// decompression buffer when EOF has been reached on the input stream.
parser_thread_handle_eof :: proc(
    engine: ^EngineInstance, 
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

// parser_thread_ensure_buffer_space compacts the local decompression buffer by moving
// any unparsed bytes to the beginning of the buffer.
parser_thread_ensure_buffer_space :: proc(
    engine: ^EngineInstance,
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
