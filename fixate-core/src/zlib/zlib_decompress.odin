package zlib

import "core:c"
import "core:mem"

// zlib_arena_alloc / zlib_arena_free back zlib-ng's z_stream allocations with the
// engine's bump arena (passed as `opaque`), so the inflate state/window live in our
// off-heap arena instead of the C heap. zfree is a no-op — the arena is freed wholesale.
zlib_arena_alloc :: proc "c" (opaque: rawptr, items: c.uint, size: c.uint) -> rawptr {
    arena := (^mem.Arena)(opaque)
    total := int(items) * int(size)
    // 16-byte align the bump offset (zlib state structs want natural alignment).
    aligned := (arena.offset + 15) & ~int(15)
    if aligned + total > len(arena.data) {
        return nil
    }
    ptr := &arena.data[aligned]
    arena.offset = aligned + total
    return ptr
}

zlib_arena_free :: proc "c" (opaque: rawptr, address: rawptr) {
    // No-op: memory is reclaimed when the engine arena is released.
}

Z_OK            :: 0
Z_STREAM_END    :: 1
Z_NEED_DICT     :: 2
Z_ERRNO         :: -1
Z_STREAM_ERROR  :: -2
Z_DATA_ERROR    :: -3
Z_MEM_ERROR     :: -4
Z_BUF_ERROR     :: -5
Z_VERSION_ERROR :: -6

Z_NO_FLUSH      :: 0
Z_PARTIAL_FLUSH :: 1
Z_SYNC_FLUSH    :: 2
Z_FULL_FLUSH    :: 3
Z_FINISH        :: 4
Z_BLOCK         :: 5
Z_TREES         :: 6

z_stream :: struct {
    next_in:   [^]u8,
    avail_in:  c.uint,
    total_in:  c.ulong,
    
    next_out:  [^]u8,
    avail_out: c.uint,
    total_out: c.ulong,
    
    msg:       cstring,
    state:     rawptr,
    
    zalloc:    rawptr,
    zfree:     rawptr,
    opaque:    rawptr,
    
    data_type: c.int,
    adler:     c.ulong,
    reserved:  c.ulong,
}

foreign import zlib "system:z"

@(default_calling_convention="c")
foreign zlib {
    inflateInit2_ :: proc(strm: ^z_stream, windowBits: c.int, version: cstring, stream_size: c.int) -> c.int ---
    inflate       :: proc(strm: ^z_stream, flush: c.int) -> c.int ---
    inflateEnd    :: proc(strm: ^z_stream) -> c.int ---
    inflateReset  :: proc(strm: ^z_stream) -> c.int ---
}

ZLIB_VERSION :: "1.2.11"

inflateInit2 :: proc(strm: ^z_stream, windowBits: c.int) -> c.int {
    return inflateInit2_(strm, windowBits, ZLIB_VERSION, size_of(z_stream))
}

Decompressor :: struct {
    stream:      z_stream,
    initialized: bool,
    stream_end:  bool,
}

decompressor_init :: proc(dec: ^Decompressor, window_bits: int, arena: ^mem.Arena = nil) -> bool {
    dec.stream = {}
    // Route zlib's allocations through the engine arena when provided.
    if arena != nil {
        dec.stream.zalloc = cast(rawptr)zlib_arena_alloc
        dec.stream.zfree  = cast(rawptr)zlib_arena_free
        dec.stream.opaque = arena
    }
    res := inflateInit2(&dec.stream, c.int(window_bits))
    if res == Z_OK {
        dec.initialized = true
        dec.stream_end = false
        return true
    }
    return false
}

decompressor_reset :: proc(dec: ^Decompressor) -> bool {
    if !dec.initialized {
        return false
    }
    res := inflateReset(&dec.stream)
    dec.stream_end = false
    return res == Z_OK
}

decompressor_destroy :: proc(dec: ^Decompressor) {
    if dec.initialized {
        inflateEnd(&dec.stream)
        dec.initialized = false
    }
}
