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

// zlib return codes (Z_*) as defined by the zlib/zlib-ng C API. Z_OK/Z_STREAM_END/Z_BUF_ERROR
// are non-fatal in the inflate loop; the negative codes denote errors.
Z_OK            :: 0
Z_STREAM_END    :: 1
Z_NEED_DICT     :: 2
Z_ERRNO         :: -1
Z_STREAM_ERROR  :: -2
Z_DATA_ERROR    :: -3
Z_MEM_ERROR     :: -4
Z_BUF_ERROR     :: -5
Z_VERSION_ERROR :: -6

// zlib flush modes passed to inflate/deflate. The engine uses Z_NO_FLUSH while streaming and
// Z_FINISH (in the generator) to terminate a deflate stream.
Z_NO_FLUSH      :: 0
Z_PARTIAL_FLUSH :: 1
Z_SYNC_FLUSH    :: 2
Z_FULL_FLUSH    :: 3
Z_FINISH        :: 4
Z_BLOCK         :: 5
Z_TREES         :: 6

// z_stream mirrors the C `z_stream` struct from the zlib/zlib-ng ABI. The engine fills in
// next_in/avail_in and next_out/avail_out around each inflate call, and sets zalloc/zfree/
// opaque so zlib's working memory is drawn from the engine arena. Field order and types
// must match the C definition exactly.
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

// Statically link the project-built zlib-ng (AVX-512) instead of `system:z`, which emits
// `-lz` and creates a dynamic dependency on whatever libz.so.1 the host happens to ship.
// Path is relative to THIS source file (fixate-core/src/zlib/); zlib-ng/build/libz.a is built
// by the Makefile's zlib-ng target before the engine.
foreign import zlib "../../zlib-ng/build/libz.a"

@(default_calling_convention="c")
foreign zlib {
    inflateInit2_ :: proc(strm: ^z_stream, windowBits: c.int, version: cstring, stream_size: c.int) -> c.int ---
    inflate       :: proc(strm: ^z_stream, flush: c.int) -> c.int ---
    inflateEnd    :: proc(strm: ^z_stream) -> c.int ---
    inflateReset  :: proc(strm: ^z_stream) -> c.int ---
}

ZLIB_VERSION :: "1.2.11"

// Convenience wrapper over the C inflateInit2_ macro that supplies the zlib version string
// and stream size. windowBits selects the window size and header type (e.g. 47 = auto-detect
// gzip/zlib with a 32 KiB window).
//
// Parameters:
//   strm: The z_stream to initialize.
//   windowBits: The zlib window-bits parameter.
//
// Returns:
//   A zlib return code (Z_OK on success).
inflateInit2 :: proc(strm: ^z_stream, windowBits: c.int) -> c.int {
    return inflateInit2_(strm, windowBits, ZLIB_VERSION, size_of(z_stream))
}

// Decompressor wraps a zlib z_stream with lifecycle flags for the engine's inflate path.
//
// Fields:
//   stream: The underlying zlib stream state.
//   initialized: True once inflateInit2 has succeeded (so destroy knows to call inflateEnd).
//   stream_end: True after a Z_STREAM_END, signalling the next chunk should reset the stream.
Decompressor :: struct {
    stream:      z_stream,
    initialized: bool,
    stream_end:  bool,
}

// Initializes the decompressor's zlib stream with the given window bits. When an arena is
// supplied, zlib's allocations are routed through it (zalloc/zfree/opaque) so the inflate
// state and window live in the engine arena rather than the C heap.
//
// Parameters:
//   dec: The Decompressor to initialize.
//   window_bits: The zlib window-bits parameter (e.g. 47 for gzip/zlib auto-detect).
//   arena: Optional arena to back zlib allocations (nil uses zlib's default allocator).
//
// Returns:
//   True if initialization succeeded.
//
// Allocator behavior:
//   When arena != nil, zlib's inflate state is allocated from the supplied arena via
//   zlib_arena_alloc.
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

// Resets the inflate state for the next concatenated stream (inflateReset), keeping the
// already-allocated state/window. Clears the stream_end flag.
//
// Parameters:
//   dec: The Decompressor to reset.
//
// Returns:
//   True if the reset succeeded; false if the decompressor was never initialized.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
decompressor_reset :: proc(dec: ^Decompressor) -> bool {
    if !dec.initialized {
        return false
    }
    res := inflateReset(&dec.stream)
    dec.stream_end = false
    return res == Z_OK
}

// Releases the decompressor's zlib resources via inflateEnd (when arena-backed, zlib_arena_free
// is a no-op and the memory is reclaimed with the arena). Idempotent: clears the initialized flag.
//
// Parameters:
//   dec: The Decompressor to destroy.
//
// Allocator behavior:
//   Frees zlib's inflate state; arena-backed allocations are reclaimed when the arena is released.
decompressor_destroy :: proc(dec: ^Decompressor) {
    if dec.initialized {
        inflateEnd(&dec.stream)
        dec.initialized = false
    }
}
