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
        // SWAR mantissa fold: consume 8 digits per step into the u64 mantissa, exactly as
        // parse_long_fast folds its integer accumulator. mantissa*10^8 + parse_8(chunk) is
        // bit-identical to eight chained `mantissa*10 + d` steps (a plain integer identity),
        // and digits/scale are advanced by the chunk width so the post-loop Clinger envelope
        // check (digits<=15 && scale<=22) sees the exact same counts as the scalar loop.
        // A chunk containing '.' or any non-digit (including an exponent byte) breaks out to
        // the scalar loop, which re-scans it and handles the dot/scale boundary or the strconv
        // fallback. Little-endian only (the fold constants assume that byte order). The fold
        // continues across the dot: once seen_dot is set, every folded digit increments scale
        // too, matching the scalar `if seen_dot do scale += 1`.
        when ODIN_ENDIAN == .Little {
            for i + 8 <= n {
                chunk := intrinsics.unaligned_load((^u64)(&s[i]))
                // swar_all_digits accepts 0x30..0x39 but NOT '.' alone — '.' (0x2E) passes its
                // nibble test, so independently reject any chunk containing '.' via a zero-byte
                // detect on chunk XOR 0x2E.. (same guard the decimal SWAR fold uses). This stops
                // a chunk straddling the dot from being folded as an integer run.
                dot_x := chunk ~ 0x2E2E2E2E2E2E2E2E
                has_dot := ((dot_x - 0x0101010101010101) & ~dot_x & 0x8080808080808080) != 0
                if has_dot do break
                if !swar_all_digits(chunk) do break   // rejects exponent/junk bytes
                mantissa = mantissa * 100_000_000 + u64(parse_8_digits_swar(chunk))
                digits += 8
                if seen_dot do scale += 8
                i += 8
            }
            // 4-wide SWAR residual for the common 4-7 digit run the 8-wide loop leaves (mirrors
            // parse_long_fast's 4-fold). MANDATORY 32-bit dot guard: parse_long_fast's 4-fold has
            // none, but a 4-byte run straddling '.' must NOT fold as an integer. mantissa*10^4 +
            // parse_4 is bit-identical to four chained mantissa*10+d.
            if i + 4 <= n {
                chunk := intrinsics.unaligned_load((^u32)(&s[i]))
                dot_x := chunk ~ 0x2E2E2E2E
                has_dot := ((dot_x - 0x01010101) & ~dot_x & 0x80808080) != 0
                if !has_dot && swar_all_digits_4(chunk) {
                    mantissa = mantissa * 10_000 + u64(parse_4_digits_swar(chunk))
                    digits += 4
                    if seen_dot do scale += 4
                    i += 4
                }
            }
        }
        for i < n {
            c := s[i]
            // Hot path: plain decimal digits dominate fixed-width numeric columns.
            if intrinsics.expect(c >= '0' && c <= '9', true) {
                mantissa = mantissa * 10 + u64(c - '0')
                digits += 1
                if seen_dot do scale += 1
                i += 1
            } else if c == '.' && !seen_dot {
                seen_dot = true
                i += 1
                // Resume the 8-wide SWAR fold on the fractional run now that the dot is
                // consumed; folded fractional digits advance both digits and scale. The
                // fractional run has no further dot, but a second '.' (malformed) must still
                // break out to the scalar loop's fallback, so keep the same dot guard.
                when ODIN_ENDIAN == .Little {
                    for i + 8 <= n {
                        chunk := intrinsics.unaligned_load((^u64)(&s[i]))
                        dot_x := chunk ~ 0x2E2E2E2E2E2E2E2E
                        has_dot := ((dot_x - 0x0101010101010101) & ~dot_x & 0x8080808080808080) != 0
                        if has_dot do break
                        if !swar_all_digits(chunk) do break
                        mantissa = mantissa * 100_000_000 + u64(parse_8_digits_swar(chunk))
                        digits += 8
                        scale += 8
                        i += 8
                    }
                    // 4-wide SWAR residual for the fractional run (scale advances with digits).
                    // Same mandatory dot guard so a second '.' (malformed) is not folded.
                    if i + 4 <= n {
                        chunk := intrinsics.unaligned_load((^u32)(&s[i]))
                        dot_x := chunk ~ 0x2E2E2E2E
                        has_dot := ((dot_x - 0x01010101) & ~dot_x & 0x80808080) != 0
                        if !has_dot && swar_all_digits_4(chunk) {
                            mantissa = mantissa * 10_000 + u64(parse_4_digits_swar(chunk))
                            digits += 4
                            scale += 4
                            i += 4
                        }
                    }
                }
            } else {
                // Exponent form or unexpected byte: defer to the correct scalar parser.
                return strconv.parse_f64(string(s))
            }
        }
    }

    if digits == 0 do return 0, false
    // The vast majority of values fall inside the exact Clinger envelope.
    if intrinsics.expect(digits <= 15 && scale <= 22, true) {
        f := f64(mantissa)
        // Apply the sign BEFORE the divide so the negation (a cheap vxorpd) overlaps the
        // latency-bound vdivsd rather than serializing after it. Float negation is used (not
        // an integer mantissa negate) so -0.0 is preserved: f64(0) negated is -0.0, and
        // -0.0 / 10^k stays -0.0 — bit-identical to the prior `neg ? -f : f` (BUG-007).
        if neg do f = -f
        if scale > 0 do f = f / POW10_F64[scale]
        return f, true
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
        // SWAR trailing-space fast skip: fixed-width fields are overwhelmingly right-padded
        // with plain ASCII spaces (0x20). Load the trailing 8 bytes as a little-endian word;
        // if every byte is 0x20 (word == 0x2020202020202020) drop all 8 at once. This collapses
        // the common 8-spaces-per-step trailing scan into one compare + branch. When the word
        // is not all-spaces (mixed content, or tab/CR/LF padding) we fall through to the exact
        // scalar loop, so the result is byte-for-byte identical to the pure-scalar version.
        end := len(s)
        when ODIN_ENDIAN == .Little {
            ALL_SPACES :: u64(0x2020202020202020)
            for end - start >= 8 {
                w := intrinsics.unaligned_load((^u64)(&s[end - 8]))
                if w != ALL_SPACES do break
                end -= 8
            }
            // Trailing-tail SWAR: after the full-chunk loop above, the residual <8 trailing bytes
            // are almost always pure ASCII spaces. Load the 8 bytes ENDING at `end` (so the top
            // byte, word-byte 7, is s[end-1]) and per-byte compare to 0x20 to count the contiguous
            // trailing-space run via a single lzcnt, replacing the per-byte `cmp $0x20; dec` scan.
            // Gated on end >= 8 so the load s[end-8 .. end] is always in-bounds (the original
            // full-chunk loop had the same >=8 precondition). tab/CR/LF and mixed content are NOT
            // consumed here — they make their byte a non-space and stop the run, then fall through
            // to the exact scalar loop below, so the trim boundary is byte-for-byte identical to
            // the pure-scalar version. Fields shorter than 8 bytes use the scalar loop only.
            if end - start >= 8 {
                w := intrinsics.unaligned_load((^u64)(&s[end - 8]))
                // sp's byte is 0 iff the input byte is 0x20 (space). zmask: 0x80 per space byte;
                // nonsp: 0x80 per NON-space byte (standard SWAR zero-byte detection).
                sp := w ~ ALL_SPACES
                zmask := (sp - 0x0101010101010101) & ~sp & 0x8080808080808080
                nonsp := (~zmask) & 0x8080808080808080
                // Count the contiguous trailing (high-end) space-run. If every byte is a space,
                // nonsp==0 and all 8 drop; otherwise the highest set bit of nonsp marks the top
                // non-space byte, and the bytes above it (word bytes hi_byte+1 .. 7) are the
                // trailing spaces. One lzcnt — no per-byte loop.
                if nonsp == 0 {
                    end -= 8
                } else {
                    hi := intrinsics.count_leading_zeros(nonsp)   // bits from MSB to top set bit
                    hi_byte := (63 - int(hi)) / 8                 // index of highest non-space byte
                    end -= (7 - hi_byte)
                }
            }
            // SWAR leading-space fast skip: the mirror of the trailing edge above. Fixed-width
            // numeric fields are also frequently LEFT-padded with plain ASCII spaces (0x20).
            // Drop full all-space 8-byte chunks at the low end, then a single masked-tail SWAR to
            // jump `start` straight to the first non-space byte via one tzcnt. As with the trailing
            // side, tab/CR/LF and mixed content are NOT consumed here — they make their byte a
            // non-space and stop the run, then fall through to the exact scalar loop below, so the
            // trim boundary is byte-for-byte identical to the pure-scalar version. Gated on the same
            // >=8 precondition so the word load s[start .. start+8] is always in-bounds.
            for end - start >= 8 {
                w := intrinsics.unaligned_load((^u64)(&s[start]))
                if w != ALL_SPACES do break
                start += 8
            }
            if end - start >= 8 {
                w := intrinsics.unaligned_load((^u64)(&s[start]))
                // Standard SWAR zero-byte detection: nonsp has 0x80 set per NON-space byte.
                sp := w ~ ALL_SPACES
                zmask := (sp - 0x0101010101010101) & ~sp & 0x8080808080808080
                nonsp := (~zmask) & 0x8080808080808080
                // Count the contiguous leading (low-end) space-run. If every byte is a space,
                // nonsp==0 and all 8 advance; otherwise the lowest set bit of nonsp marks the
                // first non-space byte, and the bytes below it are the leading spaces. One tzcnt.
                if nonsp == 0 {
                    start += 8
                } else {
                    lo := intrinsics.count_trailing_zeros(nonsp)   // bits from LSB to first set bit
                    lo_byte := int(lo) / 8                         // index of lowest non-space byte
                    start += lo_byte
                }
            }
        }
        for end > start && (s[end - 1] == ' ' || s[end - 1] == '\t' || s[end - 1] == '\r' || s[end - 1] == '\n') {
            end -= 1
        }
        for start < end && (s[start] == ' ' || s[start] == '\t' || s[start] == '\r' || s[start] == '\n') {
            start += 1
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

// swar_all_digits_4 reports whether all 4 bytes of a little-endian-loaded 32-bit word are
// ASCII digits ('0'..'9'). Same nibble test as swar_all_digits, narrowed to 32 bits.
@(require_results)
swar_all_digits_4 :: #force_inline proc(chunk: u32) -> bool {
    return ((chunk & 0xF0F0F0F0) |
            ((chunk + 0x06060606) & 0xF0F0F0F0)) == 0x30303030
}

// parse_4_digits_swar converts 4 ASCII digits (little-endian 32-bit word, first digit in the
// low byte) into their integer value with two fold steps. Caller must have validated the bytes
// with swar_all_digits_4 first. Result range 0..9999.
@(require_results)
parse_4_digits_swar :: #force_inline proc(chunk: u32) -> u32 {
    val := (chunk & 0x0F0F0F0F) * 2561 >> 8     // fold pairs of digits
    val = (val & 0x00FF00FF) * 6553601 >> 16     // fold to a single 4-digit value
    return val
}

// parse_long_fast is the public integer kernel. It is #force_inline so its SWAR fast core
// folds directly into the (force-inlined) parse_long_inline callers — eliminating the
// 6-register-push prologue + ret that the perf annotate charged ~17% of its self-time to,
// for both the flat scalar path and the ~80 extra nested array/struct int parses per record.
// The rare 19+-digit overflow-guarded path is split into the #force_no_inline parse_long_overflow
// tail so the inlined body stays small (the divide-guard loop never enters the hot caller).
parse_long_fast :: #force_inline proc(s: []u8) -> (val: i64, ok: bool) {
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
        // <=18 digits is the common case for fixed-width numeric columns (no overflow guard).
        if intrinsics.expect(num_digits <= 18, true) {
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
            // 4-digit SWAR fold for the residual (covers the common short-int case: 4..7 digits,
            // which never enter the 8-wide loop above and would otherwise run the scalar tail).
            // Folds 4 ASCII digits in one masked 32-bit word; a non-digit in the chunk falls
            // through to the scalar tail, which re-scans and returns the parse failure exactly as
            // before. Byte-identical: accum*10000 + parse_4(...) == the four chained accum*10+d.
            when ODIN_ENDIAN == .Little {
                if len(s) - idx >= 4 {
                    chunk := intrinsics.unaligned_load((^u32)(&s[idx]))
                    if swar_all_digits_4(chunk) {
                        accum = accum * 10_000 + u64(parse_4_digits_swar(chunk))
                        idx += 4
                    }
                }
            }
            // Scalar tail (1..7 residual digits, or the whole field when <8 digits). Process two
            // digits per step where >=2 remain to halve the loop-iteration/branch overhead, then
            // a single-digit step for the last odd byte. Byte-identical to the per-digit loop: a
            // non-digit in either lane fails the parse exactly as before (no early accumulate),
            // and the running accum still equals the prior accum*10+digit chain (accum*100 +
            // c0*10 + c1 == (accum*10 + c0)*10 + c1).
            for len(s) - idx >= 2 {
                c0 := i32(s[idx])     - '0'
                c1 := i32(s[idx + 1]) - '0'
                if u32(c0) > 9 || u32(c1) > 9 do return 0, false
                accum = accum * 100 + u64(c0 * 10 + c1)
                idx += 2
            }
            if idx < len(s) {
                c := s[idx]
                if !intrinsics.expect(c >= '0' && c <= '9', true) do return 0, false
                accum = accum * 10 + u64(c - '0')
                idx += 1
            }
        } else {
            // 19+ digits may overflow: out-of-line the precise per-digit guard so the
            // hardware-divide guard loop never bloats the force-inlined hot callers.
            return parse_long_overflow(s, idx, neg, accum)
        }
    }
    return neg ? -i64(accum) : i64(accum), true
}

// parse_long_overflow is the cold 19+-digit path of parse_long_fast: a per-digit accumulate
// with an exact overflow guard (a hardware divide). Kept #force_no_inline and separate so the
// common <=18-digit fast core in parse_long_fast inlines cleanly into the hot per-field loop.
@(private="file")
parse_long_overflow :: #force_no_inline proc(s: []u8, start_idx: int, neg: bool, accum0: u64) -> (val: i64, ok: bool) {
    idx := start_idx
    accum := accum0
    limit: u64 = neg ? 9223372036854775808 : 9223372036854775807
    #no_bounds_check for idx < len(s) {
        c := s[idx]
        if !intrinsics.expect(c >= '0' && c <= '9', true) do return 0, false
        digit := u64(c - '0')
        if accum > (limit - digit) / 10 do return 0, false
        accum = accum * 10 + digit
        idx += 1
    }
    return neg ? -i64(accum) : i64(accum), true
}
