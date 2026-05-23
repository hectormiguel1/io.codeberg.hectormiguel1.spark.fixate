package zlib

import "core:c"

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
