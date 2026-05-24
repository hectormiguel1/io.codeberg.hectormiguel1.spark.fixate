package writer

import "base:intrinsics"

// Trims leading and trailing whitespace characters from a byte slice.
//
// Parameters:
//   s: The input byte slice to trim.
//
// Returns:
//   trimmed: A subslice of the input byte slice with whitespace removed.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory; it returns a subslice.
trim_space_bytes :: proc(s: []u8) -> []u8 {
    start := 0
    #no_bounds_check {
        for start < len(s) && (s[start] == ' ' || s[start] == '\t' || s[start] == '\r' || s[start] == '\n') {
            start += 1
        }
        end := len(s)
        for end > start && (s[end - 1] == ' ' || s[end - 1] == '\t' || s[end - 1] == '\r' || s[end - 1] == '\n') {
            end -= 1
        }
        return s[start:end]
    }
}

// Parses a byte slice representing a decimal integer into a 64-bit signed integer.
//
// Parameters:
//   s: The byte slice to parse.
//
// Returns:
//   val: The parsed 64-bit integer value.
//   ok: True if parsing succeeded without overflow or invalid characters.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
parse_long_fast :: proc(s: []u8) -> (val: i64, ok: bool) {
    if len(s) == 0 do return 0, false
    idx := 0
    neg := false
    if s[0] == '-' {
        neg = true
        idx = 1
    } else if s[0] == '+' {
        idx = 1
    }
    if idx >= len(s) do return 0, false

    accum: u64 = 0
    num_digits := len(s) - idx

    #no_bounds_check {
        if num_digits <= 18 {
            // Up to 18 digits cannot overflow i64 (max value 10^18 - 1 < 9.22e18), so the
            // per-digit overflow guard (a hardware divide) is statically unnecessary. This
            // is the common case for fixed-width numeric columns.
            for idx < len(s) {
                c := s[idx]
                if !intrinsics.expect(c >= '0' && c <= '9', true) do return 0, false
                accum = accum * 10 + u64(c - '0')
                idx += 1
            }
        } else {
            // 19+ digits may overflow: keep the precise per-digit guard.
            limit: u64 = neg ? 9223372036854775808 : 9223372036854775807
            for idx < len(s) {
                c := s[idx]
                if !intrinsics.expect(c >= '0' && c <= '9', true) do return 0, false
                digit := u64(c - '0')
                if accum > (limit - digit) / 10 do return 0, false
                accum = accum * 10 + digit
                idx += 1
            }
        }
    }
    return neg ? -i64(accum) : i64(accum), true
}
