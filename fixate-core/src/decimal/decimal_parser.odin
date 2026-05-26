package decimal

import "base:intrinsics"

// SWAR digit helpers (local copies of the writer-package kernels; the decimal package
// cannot import writer without a cycle). swar_all_digits reports whether all 8 bytes of a
// little-endian-loaded word are ASCII digits; parse_8_digits_swar folds 8 ASCII digits
// (first digit in the low byte) into their integer value. Caller must validate with
// swar_all_digits first.
@(require_results)
swar_all_digits :: #force_inline proc(chunk: u64) -> bool {
    return ((chunk & 0xF0F0F0F0F0F0F0F0) |
            ((chunk + 0x0606060606060606) & 0xF0F0F0F0F0F0F0F0)) == 0x3030303030303030
}

@(require_results)
parse_8_digits_swar :: #force_inline proc(chunk: u64) -> u32 {
    val := (chunk & 0x0F0F0F0F0F0F0F0F) * 2561 >> 8
    val = (val & 0x00FF00FF00FF00FF) * 6553601 >> 16
    val = (val & 0x0000FFFF0000FFFF) * 42949672960001 >> 32
    return u32(val)
}

// 4-wide SWAR digit helpers (32-bit). swar_all_digits_4 reports whether all 4 bytes of a
// little-endian-loaded 32-bit word are ASCII digits ('0'..'9'); it also rejects '.' (0x2E <
// 0x30). parse_4_digits_swar folds 4 ASCII digits (first digit in the low byte) into their
// integer value (0..9999). Caller must validate with swar_all_digits_4 first.
@(require_results)
swar_all_digits_4 :: #force_inline proc(chunk: u32) -> bool {
    return ((chunk & 0xF0F0F0F0) |
            ((chunk + 0x06060606) & 0xF0F0F0F0)) == 0x30303030
}

@(require_results)
parse_4_digits_swar :: #force_inline proc(chunk: u32) -> u32 {
    val := (chunk & 0x0F0F0F0F) * 2561 >> 8
    val = (val & 0x00FF00FF) * 6553601 >> 16
    return val
}

// decimal_digit_count_4 returns the number of decimal digits in v (in 0..=9999), the count of
// significant digits in a 4-digit chunk after stripping leading zeros. v == 0 returns 0. Used
// to keep significant_digits accounting identical to the scalar folder when a 4-digit SWAR
// chunk holds the first non-zero run.
@(require_results)
decimal_digit_count_4 :: #force_inline proc(v: u32) -> int {
    if v == 0 do return 0
    if v < 10 do return 1
    if v < 100 do return 2
    if v < 1_000 do return 3
    return 4
}

// decimal_digit_count returns the number of decimal digits in v (in 0..=99_999_999), i.e.
// the count of significant digits in an 8-digit chunk after stripping leading zeros. v == 0
// returns 0 (no significant digit). Used to keep significant_digits accounting identical to
// the scalar per-digit folder when an 8-digit SWAR chunk holds the first non-zero run.
@(require_results)
decimal_digit_count :: #force_inline proc(v: u32) -> int {
    if v == 0 do return 0
    if v < 10 do return 1
    if v < 100 do return 2
    if v < 1_000 do return 3
    if v < 10_000 do return 4
    if v < 100_000 do return 5
    if v < 1_000_000 do return 6
    if v < 10_000_000 do return 7
    return 8
}

// DecimalParseState holds the running state while parsing one decimal field into an
// unscaled integer accumulator. It is parametric over the accumulator type T: i64 for
// precision <= 18 (single-instruction hardware divide in the per-digit overflow guard)
// and i128 for precision >= 19.
//
// Fields:
//   accum: The unscaled value accumulated so far.
//   dot_seen: Whether the decimal point has been consumed.
//   decimals_count: Count of fractional digits seen.
//   has_digits: Whether any digit has been parsed (validity check).
//   has_nonzero_seen: Whether a leading non-zero significant digit has been seen.
//   significant_digits: Count of significant digits (for precision checks).
//   discarded_digit: First digit dropped past the target scale (-1 = none, drives rounding).
//   any_non_zero_after_discarded: Whether any non-zero digit followed the discarded one
//                                 (HALF_EVEN tie-breaking).
DecimalParseState :: struct($T: typeid) {
    accum:                        T,
    dot_seen:                     bool,
    decimals_count:               int,
    has_digits:                   bool,
    has_nonzero_seen:             bool,
    significant_digits:           int,
    discarded_digit:              int,
    any_non_zero_after_discarded: bool,
    // Count of digits actually folded into `accum` (integer digits + within-scale
    // fractional digits). On the i64 path this bounds accum below 10^accum_digits, so
    // capping it at 18 lets us drop the per-digit hardware-divide overflow guard.
    accum_digits:                 int,
}

// Precomputed 10^p for p in 0..=38 (10^38 is the largest power that fits in i128).
// Avoids an O(p) i128 multiply loop on every decimal field parse.
@(rodata) POWERS_OF_10 := [39]i128{
    1,
    10,
    100,
    1000,
    10000,
    100000,
    1000000,
    10000000,
    100000000,
    1000000000,
    10000000000,
    100000000000,
    1000000000000,
    10000000000000,
    100000000000000,
    1000000000000000,
    10000000000000000,
    100000000000000000,
    1000000000000000000,
    10000000000000000000,
    100000000000000000000,
    1000000000000000000000,
    10000000000000000000000,
    100000000000000000000000,
    1000000000000000000000000,
    10000000000000000000000000,
    100000000000000000000000000,
    1000000000000000000000000000,
    10000000000000000000000000000,
    100000000000000000000000000000,
    1000000000000000000000000000000,
    10000000000000000000000000000000,
    100000000000000000000000000000000,
    1000000000000000000000000000000000,
    10000000000000000000000000000000000,
    100000000000000000000000000000000000,
    1000000000000000000000000000000000000,
    10000000000000000000000000000000000000,
    100000000000000000000000000000000000000,
}

// Returns 10^p as an i128, reading from the precomputed POWERS_OF_10 table for the
// common in-range case and falling back to a multiply loop only for out-of-range p.
//
// Parameters:
//   p: The exponent (expected 0..=38 for valid schemas).
//
// Returns:
//   10 raised to the power p.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
get_power_of_10 :: proc(p: int) -> i128 {
    if p < 0 || p >= len(POWERS_OF_10) {
        // Fallback for out-of-range precision (should not occur for valid schemas).
        val: i128 = 1
        for _ in 0..<p {
            val *= 10
        }
        return val
    }
    return POWERS_OF_10[p]
}

// Advances idx past any leading ASCII whitespace (space, tab, CR, LF) in s.
//
// Parameters:
//   s: The byte slice being parsed.
//   idx: Cursor (in/out) into s.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
decimal_skip_whitespace :: proc(s: []u8, idx: ^int) {
    #no_bounds_check {
        for idx^ < len(s) && (s[idx^] == ' ' || s[idx^] == '\t' || s[idx^] == '\r' || s[idx^] == '\n') {
            idx^ += 1
        }
    }
}

// Consumes an optional leading '+' or '-' sign at idx, advancing the cursor past it.
//
// Parameters:
//   s: The byte slice being parsed.
//   idx: Cursor (in/out) into s; must point at a valid byte on entry.
//
// Returns:
//   neg: True if a '-' sign was consumed.
//   ok: Always true (kept for caller symmetry).
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
decimal_parse_sign :: proc(s: []u8, idx: ^int) -> (neg: bool, ok: bool) {
    neg = false
    #no_bounds_check {
        if s[idx^] == '-' {
            neg = true
            idx^ += 1
        } else if s[idx^] == '+' {
            idx^ += 1
        }
    }
    return neg, true
}

// Folds one decimal digit into the parse state. Integer-part and within-scale
// fractional digits are accumulated (with a per-digit overflow guard against max_val);
// the first digit beyond the target scale is recorded as the discarded digit (for
// rounding) and further fractional digits only set the any_non_zero_after_discarded flag.
//
// Parameters:
//   c: The ASCII digit character.
//   scale: The target fractional scale.
//   state: The parse state to update.
//   max_val: The accumulator's maximum value (overflow bound).
//
// Returns:
//   ok: False on accumulator overflow, true otherwise.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
// `digit_cap` selects the cheap overflow path on BOTH the i64 and i128 instantiations: the
// per-digit `(max_val - digit)/10` hardware divide is replaced by a digit-count cap. Because
// accum < 10^accum_digits, capping accum_digits at `digit_cap` guarantees accum stays strictly
// below 10^digit_cap. For i64 the caller passes 18 (10^18 < MAX_I64); for i128 it passes 38
// (10^38 < MAX_I128) — in both cases the next `*10 + digit` cannot silently wrap, and any
// over-long input (more than digit_cap accumulated digits) is rejected here. The final
// `accum >= 10^precision` limit check then enforces the real precision bound. accum_digits
// counts integer-part digits plus within-scale fractional digits, identically to the SWAR
// folds, so the cap is consistent whether digits arrive via the fold or this scalar tail.
accumulate_single_digit :: proc(c: u8, scale: int, state: ^DecimalParseState($T), digit_cap: int) -> bool {
    state.has_digits = true
    digit_val := int(c - '0')

    if !state.has_nonzero_seen {
        if digit_val != 0 {
            state.has_nonzero_seen = true
            state.significant_digits = 1
        }
    } else {
        state.significant_digits += 1
    }

    if state.dot_seen {
        state.decimals_count += 1
        if state.decimals_count <= scale {
            state.accum_digits += 1
            if state.accum_digits > digit_cap do return false
            state.accum = state.accum * 10 + T(digit_val)
        } else if state.decimals_count == scale + 1 {
            state.discarded_digit = digit_val
        } else if digit_val != 0 {
            state.any_non_zero_after_discarded = true
        }
    } else {
        state.accum_digits += 1
        if state.accum_digits > digit_cap do return false
        state.accum = state.accum * 10 + T(digit_val)
    }
    return true
}

// Consumes the digit/decimal-point run starting at idx, folding each digit into the
// state via accumulate_single_digit. Stops at the first non-digit/non-dot byte. Rejects
// a second decimal point.
//
// Parameters:
//   s: The byte slice being parsed.
//   idx: Cursor (in/out) into s.
//   scale: The target fractional scale.
//   state: The parse state to update.
//   max_val: The accumulator's maximum value (overflow bound).
//
// Returns:
//   ok: False on a duplicate dot or accumulator overflow; otherwise true only if at
//   least one digit was seen (state.has_digits).
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
decimal_accumulate_digits :: proc(s: []u8, idx: ^int, scale: int, state: ^DecimalParseState($T), digit_cap: int) -> bool {
    // The i64 instantiation (digit_cap == 18) folds 8/4-wide integer runs and 4-wide
    // within-scale fractional runs; the i128 instantiation (digit_cap == 38) folds 8-wide
    // integer runs and 4-wide within-scale fractional runs, with a larger accum_digits cap
    // matching its larger headroom (10^38 < MAX_I128).
    is_i64 := digit_cap == 18
    #no_bounds_check {
        // SWAR fast path for the integer-part digit run (i64 path only). Fold 8 digits at a
        // time while no dot has been seen, 8+ bytes remain, and accum_digits <= 10 (so the
        // *10^8 fold cannot push accum past 10^18 < MAX_I64; the digit-count cap in the
        // scalar folder otherwise rejects over-long input). A chunk containing '.' or any
        // non-digit breaks out to the exact per-byte loop, which handles the dot, the scale
        // boundary, rounding, and the tail. Little-endian only (the fold constants assume it).
        when ODIN_ENDIAN == .Little {
            if is_i64 {
                for !state.dot_seen && idx^ + 8 <= len(s) && state.accum_digits <= 10 {
                    chunk := intrinsics.unaligned_load((^u64)(&s[idx^]))
                    // swar_all_digits accepts 0x30..0x39 but NOT '.' (0x2E < 0x30); a
                    // zero-byte-detect on chunk XOR 0x2E.. independently rejects any '.' in
                    // the chunk so a fractional field is never SWAR-folded as an integer run.
                    dot_x := chunk ~ 0x2E2E2E2E2E2E2E2E
                    has_dot := ((dot_x - 0x0101010101010101) & ~dot_x & 0x8080808080808080) != 0
                    if has_dot do break
                    if !swar_all_digits(chunk) do break
                    eight_val := parse_8_digits_swar(chunk)
                    state.accum = state.accum * 100_000_000 + T(eight_val)
                    state.accum_digits += 8
                    state.has_digits = true
                    if state.has_nonzero_seen {
                        state.significant_digits += 8
                    } else if eight_val != 0 {
                        state.has_nonzero_seen = true
                        state.significant_digits = decimal_digit_count(eight_val)
                    }
                    idx^ += 8
                }
                // 4-digit integer-part fold (i64 path): short Decimal(<=15,*) values have integer
                // parts < 8 digits, so the 8-wide loop above runs 0 times for them. Fold 4 integer
                // digits in one masked 32-bit word while no dot has been seen, 4+ bytes remain, and
                // accum_digits <= 14 (so accum*10^4 stays below 10^18 < MAX_I64). A chunk holding a
                // '.' or non-digit breaks out to the exact per-byte loop. Byte-identical to four
                // accumulate_single_digit integer-part calls: same accum*10^4+val4, same
                // accum_digits += 4, same has_nonzero/significant_digits accounting (via
                // decimal_digit_count on the first non-zero run), same over-long reject (cap stops
                // the fold and the scalar tail then rejects digit 19+ exactly as before).
                for !state.dot_seen && idx^ + 4 <= len(s) && state.accum_digits <= 14 {
                    chunk := intrinsics.unaligned_load((^u32)(&s[idx^]))
                    dot_x := chunk ~ 0x2E2E2E2E
                    has_dot := ((dot_x - 0x01010101) & ~dot_x & 0x80808080) != 0
                    if has_dot do break
                    if !swar_all_digits_4(chunk) do break
                    four_val := parse_4_digits_swar(chunk)
                    state.accum = state.accum * 10_000 + T(four_val)
                    state.accum_digits += 4
                    state.has_digits = true
                    if state.has_nonzero_seen {
                        state.significant_digits += 4
                    } else if four_val != 0 {
                        state.has_nonzero_seen = true
                        state.significant_digits = decimal_digit_count_4(four_val)
                    }
                    idx^ += 4
                }
                // 4-digit fractional-run fold (i64 path): short Decimal scales (2..6) fold their
                // within-scale fractional digits here instead of one-at-a-time. Folds ONLY when it
                // is provably byte-identical to four accumulate_single_digit fractional calls:
                //   - the dot has been consumed (dot_seen),
                //   - a leading non-zero was already seen (has_nonzero_seen) — so significant_digits
                //     just increments by 4 (no first-non-zero decimal_digit_count subtlety),
                //   - all 4 digits land WITHIN scale (decimals_count + 4 <= scale) — so none reaches
                //     the discard boundary (discarded_digit / any_non_zero_after_discarded untouched),
                //   - accum_digits <= 14 (accum*10^4 < 10^18 < MAX_I64).
                // Any chunk crossing the scale boundary, before the dot, with leading zeros, holding
                // a non-digit, or near the overflow cap falls through to the exact per-byte folder.
                for state.dot_seen && state.has_nonzero_seen && idx^ + 4 <= len(s) &&
                    state.decimals_count + 4 <= scale && state.accum_digits <= 14 {
                    chunk := intrinsics.unaligned_load((^u32)(&s[idx^]))
                    if !swar_all_digits_4(chunk) do break   // also rejects '.' (0x2E < 0x30)
                    four_val := parse_4_digits_swar(chunk)
                    state.accum = state.accum * 10_000 + T(four_val)
                    state.accum_digits += 4
                    state.decimals_count += 4
                    state.significant_digits += 4
                    state.has_digits = true
                    idx^ += 4
                }
            } else {
                // i128 (precision>=19) integer-part SWAR fold. Structurally identical to the
                // i64 block above, but the accum is i128 so the *10^8 fold has far more
                // headroom: cap accum_digits at 30 so accum stays below 10^30 and the next
                // *10^8 cannot exceed 10^38-1 (MAX_I128 unscaled bound). The per-digit overflow
                // guard the scalar i128 path applies is statically unnecessary here because the
                // cap keeps the value well within range; any over-long input is then rejected by
                // the scalar tail's digit_cap (38) or the final `accum >= 10^precision` check.
                // accum_digits is now tracked on the i128 scalar tail too (via the shared
                // digit_cap), so it stays consistent across this fold and the per-digit folder.
                for !state.dot_seen && idx^ + 8 <= len(s) && state.accum_digits <= 30 {
                    chunk := intrinsics.unaligned_load((^u64)(&s[idx^]))
                    dot_x := chunk ~ 0x2E2E2E2E2E2E2E2E
                    has_dot := ((dot_x - 0x0101010101010101) & ~dot_x & 0x8080808080808080) != 0
                    if has_dot do break
                    if !swar_all_digits(chunk) do break
                    eight_val := parse_8_digits_swar(chunk)
                    state.accum = state.accum * 100_000_000 + T(eight_val)
                    state.accum_digits += 8
                    state.has_digits = true
                    if state.has_nonzero_seen {
                        state.significant_digits += 8
                    } else if eight_val != 0 {
                        state.has_nonzero_seen = true
                        state.significant_digits = decimal_digit_count(eight_val)
                    }
                    idx^ += 8
                }
                // 4-digit fractional-run fold (i128 path). Mirrors the i64 fractional fold:
                // folds ONLY when provably byte-identical to four accumulate_single_digit
                // fractional calls — the dot has been consumed, a leading non-zero was already
                // seen (so significant_digits just += 4, no first-non-zero subtlety), all 4
                // digits land WITHIN scale (decimals_count + 4 <= scale, so the discard boundary
                // is never reached), and accum_digits <= 30 (so accum*10^4 < 10^34 < MAX_I128).
                // Any chunk crossing the scale boundary, before the dot, with leading zeros, a
                // non-digit, or near the cap falls through to the exact per-byte folder. This
                // removes the per-fractional-digit 128-bit divide guard on the i128 path
                // (Decimal(28,6) / Decimal(20,4) etc.), folding 4 digits in one masked op.
                for state.dot_seen && state.has_nonzero_seen && idx^ + 4 <= len(s) &&
                    state.decimals_count + 4 <= scale && state.accum_digits <= 30 {
                    chunk := intrinsics.unaligned_load((^u32)(&s[idx^]))
                    if !swar_all_digits_4(chunk) do break   // also rejects '.' (0x2E < 0x30)
                    four_val := parse_4_digits_swar(chunk)
                    state.accum = state.accum * 10_000 + T(four_val)
                    state.accum_digits += 4
                    state.decimals_count += 4
                    state.significant_digits += 4
                    state.has_digits = true
                    idx^ += 4
                }
            }
        }
        for idx^ < len(s) {
            c := s[idx^]
            if c == '.' {
                if state.dot_seen do return false
                state.dot_seen = true
            } else if c >= '0' && c <= '9' {
                if !accumulate_single_digit(c, scale, state, digit_cap) do return false
            } else {
                break
            }
            idx^ += 1
        }
    }
    return state.has_digits
}

// Right-pads the accumulator with trailing zeros until it represents exactly `scale`
// fractional digits (e.g. "1.2" at scale 4 becomes the unscaled 12000), guarding against
// overflow on each multiply-by-ten.
//
// Parameters:
//   state: The parse state to update.
//   scale: The target fractional scale.
//   max_val: The accumulator's maximum value (overflow bound).
//
// Returns:
//   ok: False on accumulator overflow, true otherwise.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
decimal_apply_padding :: proc(state: ^DecimalParseState($T), scale: int, max_val: T) -> bool {
    pad := scale - state.decimals_count
    if pad > 0 {
        // Single table-lookup multiply + one overflow pre-check, replacing the per-step
        // `accum > max_val/10` guard (a 128-bit divide on the i128 path) that ran `pad` times.
        // The scalar loop fails iff some intermediate accum*10^k exceeds max_val/10; because the
        // accumulator grows monotonically, the binding step is the last one, so the loop's
        // failure condition is exactly accum*10^pad > max_val. Equivalently accum > max_val/p10
        // (integer division: accum > floor(max_val/p10) <=> accum*p10 > max_val), so this single
        // check is byte-identical to the loop. pad is bounded by scale (<= precision <= 38), so
        // POWERS_OF_10[pad] is always in range and 10^pad fits in i128.
        p10 := T(POWERS_OF_10[pad])
        if state.accum > max_val / p10 do return false
        state.accum *= p10
        if state.has_nonzero_seen {
            state.significant_digits += pad
        }
        state.decimals_count = scale
    }
    if !state.has_nonzero_seen {
        state.significant_digits = 1
    }
    return true
}

// Applies rounding to the accumulator based on the digit discarded past the target scale.
// Supports HALF_UP (0), HALF_EVEN/bankers (1), and DOWN/truncate (2). A no-op when no
// digit was discarded.
//
// Parameters:
//   state: The parse state to update.
//   rounding_mode: 0=HALF_UP, 1=HALF_EVEN, 2=DOWN (matches RoundingMode FFI codes).
//   max_val: The accumulator's maximum value (overflow bound).
//
// Returns:
//   ok: False if rounding up would overflow the accumulator, true otherwise.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
decimal_apply_rounding :: proc(state: ^DecimalParseState($T), rounding_mode: int, max_val: T) -> bool {
    if state.discarded_digit == -1 do return true
    round_up := false
    switch rounding_mode {
    case 0: // HALF_UP
        round_up = state.discarded_digit >= 5
    case 1: // HALF_EVEN
        if state.discarded_digit > 5 {
            round_up = true
        } else if state.discarded_digit == 5 {
            round_up = state.any_non_zero_after_discarded || (state.accum % 2 != 0)
        }
    case 2: // DOWN
        round_up = false
    }
    if round_up {
        if state.accum == max_val do return false
        state.accum += 1
    }
    return true
}

// Generic decimal parse, instantiated for T=i64 (fast path) and T=i128. Parses an
// optionally-signed decimal string into its unscaled integer value at the target scale,
// applying padding, rounding, and a final precision (limit) check. Trailing whitespace is
// allowed; any other trailing byte is rejected.
//
// Parameters:
//   s: The field bytes to parse.
//   precision: The decimal precision (the unscaled value must be < 10^precision).
//   scale: The target fractional scale.
//   rounding_mode: 0=HALF_UP, 1=HALF_EVEN, 2=DOWN.
//   max_val: The accumulator type's maximum value (overflow bound).
//
// Returns:
//   unscaled: The unscaled integer value (negated if the input was negative).
//   ok: False on empty/malformed input, overflow, or precision violation.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
parse_decimal_generic :: proc(s: []u8, precision, scale: int, rounding_mode: int, max_val: $T) -> (unscaled: T, ok: bool) {
    if len(s) == 0 do return 0, false
    idx := 0
    decimal_skip_whitespace(s, &idx)
    if idx >= len(s) do return 0, false

    neg := false
    neg, ok = decimal_parse_sign(s, &idx)
    if !ok || idx >= len(s) do return 0, false

    state := DecimalParseState(T){discarded_digit = -1}
    // Drop the per-digit hardware divide on BOTH paths and cap accumulated digits instead:
    // i64 caps at 18 (accum < 10^18 < MAX_I64), i128 caps at 38 (accum < 10^38 < MAX_I128).
    // The final `accum >= 10^precision` check below enforces the real precision bound.
    digit_cap := max_val == T(MAX_I64) ? 18 : 38
    if !decimal_accumulate_digits(s, &idx, scale, &state, digit_cap) do return 0, false

    for idx < len(s) {
        if s[idx] != ' ' && s[idx] != '\t' && s[idx] != '\r' && s[idx] != '\n' do return 0, false
        idx += 1
    }

    if !decimal_apply_padding(&state, scale, max_val) do return 0, false
    if !decimal_apply_rounding(&state, rounding_mode, max_val) do return 0, false

    limit := T(get_power_of_10(precision))
    if state.accum >= limit do return 0, false

    return neg ? -state.accum : state.accum, true
}

// Smart dispatch: precision <= 18 fits in i64 (whose unscaled max ~9.22e18 exceeds
// 10^18), so use the i64 fast path; precision >= 19 needs i128.
MAX_I64 :: i64(0x7fffffffffffffff)
MAX_I128 :: i128(0x7fffffffffffffffffffffffffffffff)

// Parses a decimal field into its unscaled i128 value, dispatching to the i64 fast path
// when precision <= 18 (whose unscaled max exceeds 10^18) and to the i128 path otherwise.
//
// Parameters:
//   s: The field bytes to parse.
//   precision: The decimal precision.
//   scale: The target fractional scale.
//   rounding_mode: 0=HALF_UP, 1=HALF_EVEN, 2=DOWN.
//
// Returns:
//   unscaled: The unscaled integer value, widened to i128.
//   ok: False on malformed input, overflow, or precision violation.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
parse_decimal_fast :: proc(s: []u8, precision, scale: int, rounding_mode: int) -> (unscaled: i128, ok: bool) {
    if precision <= 18 {
        val, k := parse_decimal_generic(s, precision, scale, rounding_mode, MAX_I64)
        return i128(val), k
    }
    return parse_decimal_generic(s, precision, scale, rounding_mode, MAX_I128)
}

// Serializes a signed i128 into the minimal big-endian two's-complement byte form used by
// Java BigInteger (Spark's wire format for large decimals): leading sign bytes are trimmed,
// keeping one extra byte when needed so the sign bit is preserved. Zero encodes as a single
// 0x00 byte.
//
// Parameters:
//   val: The unscaled 128-bit value to serialize.
//   buf: Destination buffer (must hold at least 16 bytes).
//
// Returns:
//   byte_count: Number of bytes written to buf.
//
// Allocator behavior:
//   This procedure does not allocate dynamic memory.
i128_to_biginteger_bytes :: proc(val: i128, buf: []u8) -> (byte_count: int) {
    byte_buf: [16]u8
    uval := transmute(u128)val
    hi := u64(uval >> 64)
    lo := u64(uval)
    when ODIN_ENDIAN == .Little {
        // Materialize the big-endian two's-complement bytes via two byte-swaps of the u64
        // halves (hi -> byte_buf[0:8], lo -> byte_buf[8:16]). Bit-identical to the prior
        // byte_buf[15-i]=u8(temp); temp>>=8 shift loop, but 2 BSWAP + 2 stores instead of 16
        // dependent shift/mask/store steps. byte_swap is a portable Odin builtin (REV on arm64).
        (transmute(^u64)&byte_buf[0])^ = intrinsics.byte_swap(hi)
        (transmute(^u64)&byte_buf[8])^ = intrinsics.byte_swap(lo)
    } else {
        temp := val
        #unroll for i in 0..<16 {
            byte_buf[15 - i] = u8(temp & 0xFF)
            temp >>= 8
        }
    }
    
    sign_byte := u8(val < 0 ? 0xFF : 0x00)
    // start_idx = number of leading bytes equal to the sign byte (the minimal big-endian
    // two's-complement form trims them). XOR each u64 half with the sign extension so leading
    // sign bytes become zero, then one count_leading_zeros per half locates the first byte that
    // differs from the sign byte — replacing the up-to-16-iteration per-byte scan. Operates on
    // the value (endianness-independent); both halves all-sign-bytes => 16, preserving the
    // EDGE-007 (val 0 / -1) branch below. The msb sign-extension fixup below still applies.
    sign_word := val < 0 ? ~u64(0) : u64(0)
    diff_hi := hi ~ sign_word
    diff_lo := lo ~ sign_word
    start_idx := 0
    if diff_hi != 0 {
        start_idx = int(intrinsics.count_leading_zeros(diff_hi)) / 8
    } else if diff_lo != 0 {
        start_idx = 8 + int(intrinsics.count_leading_zeros(diff_lo)) / 8
    } else {
        start_idx = 16
    }
    
    if start_idx == 16 {
        // All bytes equal the sign byte: the value is 0 (sign_byte 0x00) or -1
        // (sign_byte 0xFF). Emit the single sign byte so −1 encodes BigInteger(−1),
        // not 0 (EDGE-007).
        buf[0] = sign_byte
        return 1
    }
    
    msb_set := (byte_buf[start_idx] & 0x80) != 0
    is_negative := val < 0
    if msb_set != is_negative {
        if start_idx > 0 do start_idx -= 1
    }
    
    length := 16 - start_idx
    copy(buf[:length], byte_buf[start_idx:])
    return length
}
