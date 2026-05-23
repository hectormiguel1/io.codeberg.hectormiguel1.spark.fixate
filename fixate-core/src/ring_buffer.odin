package fixate

// RingBuffer1Header represents the off-heap control block for the raw compressed chunk buffer.
RingBuffer1Header :: struct {
    capacity:            i64, // Size of the data buffer in bytes
    write_ptr:           i64, // Monotonic byte write pointer (updated by Scala)
    read_ptr:            i64, // Monotonic byte read pointer (updated by Odin)
    eof:                 i32, // EOF flag set by Scala (1 = EOF, 0 = active)
    _padding:            i32, // Alignment padding
    full_stalls_count:   i64, // Number of distinct write stall events (telemetry)
    full_stalls_time_ns: i64, // Total nanoseconds spent stalled on writes (telemetry)
}

// Helper to calculate space available in Ring Buffer 1
rb1_space_available :: proc(header: ^RingBuffer1Header) -> i64 {
    return header.capacity - (header.write_ptr - header.read_ptr)
}

// Helper to calculate unread data in Ring Buffer 1
rb1_unread_data :: proc(header: ^RingBuffer1Header) -> i64 {
    return header.write_ptr - header.read_ptr
}
