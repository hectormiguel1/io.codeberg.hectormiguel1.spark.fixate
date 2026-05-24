package writer

import "base:intrinsics"
import "core:strconv"

// parse_f64_default is the scalar f64 kernel: a thin []u8 wrapper over core:strconv's
// correctly-rounded float parser. It is the fallback implementation; parse_f64_fast is
// the default stored behind engine.Dispatch.parse_f64.
parse_f64_default :: proc(s: []u8) -> (val: f64, ok: bool) {
    return strconv.parse_f64(string(s))
}

// Exactly-representable f64 powers of ten (10^0..10^22). Beyond 10^22, 10^k is no longer
// exact in f64, which would break the correctly-rounded fast path below.
@(rodata)
POW10_F64 := [23]f64{
    1e0,  1e1,  1e2,  1e3,  1e4,  1e5,  1e6,  1e7,  1e8,  1e9,  1e10, 1e11,
    1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19, 1e20, 1e21, 1e22,
}

// parse_f64_fast parses a plain fixed-point decimal (optional sign, digits, optional '.',
// digits) via the Clinger fast path: accumulate the significant digits into a u64 mantissa
// and divide by 10^scale. When the mantissa fits in 2^53 (<=15 digits) and scale <= 22,
// both f64(mantissa) and POW10_F64[scale] are exact and the single division is
// correctly rounded — i.e. bit-identical to a correct strconv. Anything outside that
// envelope (exponent form, too many digits, large scale, leading/trailing junk) falls
// back to strconv.parse_f64, so the result always matches the scalar parser exactly.
parse_f64_fast :: proc(s: []u8) -> (val: f64, ok: bool) {
    n := len(s)
    if n == 0 do return 0, false
    i := 0
    neg := false
    if s[0] == '-' {
        neg = true
        i = 1
    } else if s[0] == '+' {
        i = 1
    }

    mantissa: u64 = 0
    digits := 0     // count of digits folded into the mantissa
    scale := 0      // fractional digit count
    seen_dot := false

    #no_bounds_check {
        for i < n {
            c := s[i]
            if c >= '0' && c <= '9' {
                mantissa = mantissa * 10 + u64(c - '0')
                digits += 1
                if seen_dot do scale += 1
                i += 1
            } else if c == '.' && !seen_dot {
                seen_dot = true
                i += 1
            } else {
                // Exponent form or unexpected byte: defer to the correct scalar parser.
                return strconv.parse_f64(string(s))
            }
        }
    }

    if digits == 0 do return 0, false
    if digits <= 15 && scale <= 22 {
        f := f64(mantissa)
        if scale > 0 do f = f / POW10_F64[scale]
        return neg ? -f : f, true
    }
    // Outside the exact envelope: fall back for a correctly-rounded result.
    return strconv.parse_f64(string(s))
}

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
trim_space_bytes :: #force_inline proc(s: []u8) -> []u8 {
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
// swar_all_digits reports whether all 8 bytes of a little-endian-loaded word are ASCII
// digits ('0'..'9'). For each byte b, the high nibble must be 0x3 both as-is and after
// adding 6 (so 0x3A..0x3F — ':' etc. — are rejected). One branchless test over 8 bytes.
@(require_results)
swar_all_digits :: #force_inline proc(chunk: u64) -> bool {
    return ((chunk & 0xF0F0F0F0F0F0F0F0) |
            ((chunk + 0x0606060606060606) & 0xF0F0F0F0F0F0F0F0)) == 0x3030303030303030
}

// parse_8_digits_swar converts 8 ASCII digits (little-endian word, first digit in the low
// byte) into their integer value using SWAR: mask each digit to its low nibble, then fold
// adjacent 1->2->4->8 digit groups with three multiply/shift steps. Caller must have
// validated the bytes with swar_all_digits first.
@(require_results)
parse_8_digits_swar :: #force_inline proc(chunk: u64) -> u32 {
    val := (chunk & 0x0F0F0F0F0F0F0F0F) * 2561 >> 8
    val = (val & 0x00FF00FF00FF00FF) * 6553601 >> 16
    val = (val & 0x0000FFFF0000FFFF) * 42949672960001 >> 32
    return u32(val)
}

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
            //
            // SWAR fast path: consume 8 digits per step in one 64-bit word (only on
            // little-endian targets; the digit-fold constants assume that byte order). A
            // chunk containing a non-digit breaks out to the scalar loop, which re-scans it
            // and returns the parse failure. <=18 digits keeps accum*1e8 within u64.
            when ODIN_ENDIAN == .Little {
                for len(s) - idx >= 8 {
                    chunk := intrinsics.unaligned_load((^u64)(&s[idx]))
                    if !swar_all_digits(chunk) do break
                    accum = accum * 100_000_000 + u64(parse_8_digits_swar(chunk))
                    idx += 8
                }
            }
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
