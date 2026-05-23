package decimal

// Parametric over the accumulator type T: i64 for precision <= 18 (single-instruction
// hardware divide in the per-digit overflow guard) and i128 for precision >= 19.
DecimalParseState :: struct($T: typeid) {
    accum:                        T,
    dot_seen:                     bool,
    decimals_count:               int,
    has_digits:                   bool,
    has_nonzero_seen:             bool,
    significant_digits:           int,
    discarded_digit:              int,
    any_non_zero_after_discarded: bool,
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

decimal_skip_whitespace :: proc(s: []u8, idx: ^int) {
    #no_bounds_check {
        for idx^ < len(s) && (s[idx^] == ' ' || s[idx^] == '\t' || s[idx^] == '\r' || s[idx^] == '\n') {
            idx^ += 1
        }
    }
}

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

accumulate_single_digit :: proc(c: u8, scale: int, state: ^DecimalParseState($T), max_val: T) -> bool {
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
            if state.accum > (max_val - T(digit_val)) / 10 do return false
            state.accum = state.accum * 10 + T(digit_val)
        } else if state.decimals_count == scale + 1 {
            state.discarded_digit = digit_val
        } else if digit_val != 0 {
            state.any_non_zero_after_discarded = true
        }
    } else {
        if state.accum > (max_val - T(digit_val)) / 10 do return false
        state.accum = state.accum * 10 + T(digit_val)
    }
    return true
}

decimal_accumulate_digits :: proc(s: []u8, idx: ^int, scale: int, state: ^DecimalParseState($T), max_val: T) -> bool {
    #no_bounds_check {
        for idx^ < len(s) {
            c := s[idx^]
            if c == '.' {
                if state.dot_seen do return false
                state.dot_seen = true
            } else if c >= '0' && c <= '9' {
                if !accumulate_single_digit(c, scale, state, max_val) do return false
            } else {
                break
            }
            idx^ += 1
        }
    }
    return state.has_digits
}

decimal_apply_padding :: proc(state: ^DecimalParseState($T), scale: int, max_val: T) -> bool {
    for state.decimals_count < scale {
        if state.accum > max_val / 10 do return false
        state.accum *= 10
        state.decimals_count += 1
        if state.has_nonzero_seen {
            state.significant_digits += 1
        }
    }
    if !state.has_nonzero_seen {
        state.significant_digits = 1
    }
    return true
}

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

// Generic decimal parse. Instantiated for T=i64 (fast path) and T=i128.
parse_decimal_generic :: proc(s: []u8, precision, scale: int, rounding_mode: int, max_val: $T) -> (unscaled: T, ok: bool) {
    if len(s) == 0 do return 0, false
    idx := 0
    decimal_skip_whitespace(s, &idx)
    if idx >= len(s) do return 0, false

    neg := false
    neg, ok = decimal_parse_sign(s, &idx)
    if !ok || idx >= len(s) do return 0, false

    state := DecimalParseState(T){discarded_digit = -1}
    if !decimal_accumulate_digits(s, &idx, scale, &state, max_val) do return 0, false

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

parse_decimal_fast :: proc(s: []u8, precision, scale: int, rounding_mode: int) -> (unscaled: i128, ok: bool) {
    if precision <= 18 {
        val, k := parse_decimal_generic(s, precision, scale, rounding_mode, MAX_I64)
        return i128(val), k
    }
    return parse_decimal_generic(s, precision, scale, rounding_mode, MAX_I128)
}

i128_to_biginteger_bytes :: proc(val: i128, buf: []u8) -> (byte_count: int) {
    temp := val
    byte_buf: [16]u8
    for i in 0..<16 {
        byte_buf[15 - i] = u8(temp & 0xFF)
        temp >>= 8
    }
    
    sign_byte := u8(val < 0 ? 0xFF : 0x00)
    start_idx := 0
    for start_idx < 16 {
        if byte_buf[start_idx] != sign_byte do break
        start_idx += 1
    }
    
    if start_idx == 16 {
        buf[0] = 0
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
