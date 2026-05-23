package decimal

DecimalParseState :: struct {
    accum:                        i128,
    dot_seen:                     bool,
    decimals_count:               int,
    has_digits:                   bool,
    has_nonzero_seen:             bool,
    significant_digits:           int,
    discarded_digit:              int,
    any_non_zero_after_discarded: bool,
}

get_power_of_10 :: proc(p: int) -> i128 {
    val: i128 = 1
    for i in 0..<p {
        val *= 10
    }
    return val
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

accumulate_single_digit :: proc(c: u8, scale: int, state: ^DecimalParseState, max_i128: i128) -> bool {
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
            if state.accum > (max_i128 - i128(digit_val)) / 10 do return false
            state.accum = state.accum * 10 + i128(digit_val)
        } else if state.decimals_count == scale + 1 {
            state.discarded_digit = digit_val
        } else if digit_val != 0 {
            state.any_non_zero_after_discarded = true
        }
    } else {
        if state.accum > (max_i128 - i128(digit_val)) / 10 do return false
        state.accum = state.accum * 10 + i128(digit_val)
    }
    return true
}

decimal_accumulate_digits :: proc(s: []u8, idx: ^int, scale: int, state: ^DecimalParseState) -> bool {
    max_i128 := i128(0x7fffffffffffffffffffffffffffffff)
    #no_bounds_check {
        for idx^ < len(s) {
            c := s[idx^]
            if c == '.' {
                if state.dot_seen do return false
                state.dot_seen = true
            } else if c >= '0' && c <= '9' {
                if !accumulate_single_digit(c, scale, state, max_i128) do return false
            } else {
                break
            }
            idx^ += 1
        }
    }
    return state.has_digits
}

decimal_apply_padding :: proc(state: ^DecimalParseState, scale: int, max_i128: i128) -> bool {
    for state.decimals_count < scale {
        if state.accum > max_i128 / 10 do return false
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

decimal_apply_rounding :: proc(state: ^DecimalParseState, rounding_mode: int, max_i128: i128) -> bool {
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
        if state.accum == max_i128 do return false
        state.accum += 1
    }
    return true
}

parse_decimal_fast :: proc(s: []u8, precision, scale: int, rounding_mode: int) -> (unscaled: i128, ok: bool) {
    if len(s) == 0 do return 0, false
    max_i128 := i128(0x7fffffffffffffffffffffffffffffff)
    idx := 0
    decimal_skip_whitespace(s, &idx)
    if idx >= len(s) do return 0, false
    
    neg := false
    neg, ok = decimal_parse_sign(s, &idx)
    if !ok || idx >= len(s) do return 0, false
    
    state := DecimalParseState{discarded_digit = -1}
    if !decimal_accumulate_digits(s, &idx, scale, &state) do return 0, false
    
    for idx < len(s) {
        if s[idx] != ' ' && s[idx] != '\t' && s[idx] != '\r' && s[idx] != '\n' do return 0, false
        idx += 1
    }
    
    if !decimal_apply_padding(&state, scale, max_i128) do return 0, false
    if !decimal_apply_rounding(&state, rounding_mode, max_i128) do return 0, false
    
    limit := get_power_of_10(precision)
    if state.accum >= limit do return 0, false
    
    return neg ? -state.accum : state.accum, true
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
