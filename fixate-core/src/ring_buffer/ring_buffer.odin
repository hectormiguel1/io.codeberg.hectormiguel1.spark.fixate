package ring_buffer

import "base:intrinsics"

// RingBuffer1Header is the shared SPSC ring-buffer control block for the compressed/raw
// input stream (RB1). The Scala background reader (producer) advances write_ptr; the parser
// (consumer) advances read_ptr; both are accessed atomically. write_ptr and read_ptr sit on
// separate cache lines (via _pad1/_pad2) to avoid false sharing. The header is followed in
// memory by the `capacity`-byte data region. The layout matches the Scala
// RingBuffer1HeaderLayout.
//
// Fields:
//   capacity: Size of the data region in bytes.
//   write_ptr: Monotonic producer offset (bytes written).
//   read_ptr: Monotonic consumer offset (bytes consumed).
//   eof: Set non-zero by the producer at end of input.
//   full_stalls_count/full_stalls_time_ns: Producer stall telemetry (buffer-full waits).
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

// Returns the number of free bytes currently available for the producer to write into RB1,
// using acquire loads of the write and read pointers.
//
// Parameters:
//   header: The RB1 header.
//
// Returns:
//   The free space in bytes (capacity minus outstanding unread bytes).
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
rb1_space_available :: proc(header: ^RingBuffer1Header) -> i64 {
    write_ptr := intrinsics.atomic_load_explicit(&header.write_ptr, .Acquire)
    read_ptr  := intrinsics.atomic_load_explicit(&header.read_ptr, .Acquire)
    return header.capacity - (write_ptr - read_ptr)
}

// Returns the number of unread bytes currently buffered in RB1 (available for the consumer
// to read), using acquire loads of the write and read pointers.
//
// Parameters:
//   header: The RB1 header.
//
// Returns:
//   The unread byte count (write_ptr - read_ptr).
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
rb1_unread_data :: proc(header: ^RingBuffer1Header) -> i64 {
    write_ptr := intrinsics.atomic_load_explicit(&header.write_ptr, .Acquire)
    read_ptr  := intrinsics.atomic_load_explicit(&header.read_ptr, .Acquire)
    return write_ptr - read_ptr
}
