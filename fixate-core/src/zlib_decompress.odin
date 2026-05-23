package fixate

import "core:c"

// zlib error codes and constants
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

// z_stream structure representing the decompression state.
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

// Bindings to the C zlib library compiled/linked into the final library.
foreign import zlib "system:z"

@(default_calling_convention="c")
foreign zlib {
    inflateInit2_ :: proc(strm: ^z_stream, windowBits: c.int, version: cstring, stream_size: c.int) -> c.int ---
    inflate       :: proc(strm: ^z_stream, flush: c.int) -> c.int ---
    inflateEnd    :: proc(strm: ^z_stream) -> c.int ---
    inflateReset  :: proc(strm: ^z_stream) -> c.int ---
}

ZLIB_VERSION :: "1.2.11"

// Wrapper to initialize the z_stream with window size (e.g. 47 for gzip/zlib auto-detect).
inflateInit2 :: proc(strm: ^z_stream, windowBits: c.int) -> c.int {
    return inflateInit2_(strm, windowBits, ZLIB_VERSION, size_of(z_stream))
}

// Decompressor encapsulates zlib-ng state and tracks stream completion.
Decompressor :: struct {
    stream:      z_stream,
    initialized: bool,
    stream_end:  bool,
}

// Initializes the decompressor with a given window size (47 for GZIP/ZLIB auto-detect).
decompressor_init :: proc(dec: ^Decompressor, window_bits: int) -> bool {
    dec.stream = {}
    res := inflateInit2(&dec.stream, c.int(window_bits))
    if res == Z_OK {
        dec.initialized = true
        dec.stream_end = false
        return true
    }
    return false
}

// Resets the decompressor state (reusing internal allocations) to prepare for a new member.
decompressor_reset :: proc(dec: ^Decompressor) -> bool {
    if !dec.initialized {
        return false
    }
    res := inflateReset(&dec.stream)
    dec.stream_end = false
    return res == Z_OK
}

// Frees the internal state allocated by zlib.
decompressor_destroy :: proc(dec: ^Decompressor) {
    if dec.initialized {
        inflateEnd(&dec.stream)
        dec.initialized = false
    }
}
