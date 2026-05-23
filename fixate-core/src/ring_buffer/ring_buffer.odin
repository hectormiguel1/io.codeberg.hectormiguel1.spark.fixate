package ring_buffer

import "base:intrinsics"

RingBuffer1Header :: struct {
    capacity:            i64,
    write_ptr:           i64,
    _pad1:               [48]u8,
    read_ptr:            i64,
    _pad2:               [56]u8,
    eof:                 i32,
    _padding:            i32,
    full_stalls_count:   i64,
    full_stalls_time_ns: i64,
}

rb1_space_available :: proc(header: ^RingBuffer1Header) -> i64 {
    write_ptr := intrinsics.atomic_load_explicit(&header.write_ptr, .Acquire)
    read_ptr  := intrinsics.atomic_load_explicit(&header.read_ptr, .Acquire)
    return header.capacity - (write_ptr - read_ptr)
}

rb1_unread_data :: proc(header: ^RingBuffer1Header) -> i64 {
    write_ptr := intrinsics.atomic_load_explicit(&header.write_ptr, .Acquire)
    read_ptr  := intrinsics.atomic_load_explicit(&header.read_ptr, .Acquire)
    return write_ptr - read_ptr
}
