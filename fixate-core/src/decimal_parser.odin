package fixate

// parse_decimal_fast parses a decimal string (e.g. "123.45", " -12.0 ", or "+0.005")
// into a 128-bit unscaled integer based on the schema's scale, ignoring leading/trailing whitespace.
parse_decimal_fast :: proc(s: []u8, scale: int) -> (unscaled: i128, ok: bool) {
    if len(s) == 0 {
        return 0, false
    }
    
    idx := 0
    // Skip leading whitespace
    for idx < len(s) && (s[idx] == ' ' || s[idx] == '\t' || s[idx] == '\r' || s[idx] == '\n') {
        idx += 1
    }
    if idx >= len(s) {
        return 0, false
    }
    
    neg := false
    if s[idx] == '-' {
        neg = true
        idx += 1
    } else if s[idx] == '+' {
        idx += 1
    }
    if idx >= len(s) {
        return 0, false
    }
    
    accum: i128 = 0
    dot_seen := false
    decimals_count := 0
    has_digits := false
    
    for idx < len(s) {
        c := s[idx]
        if c == '.' {
            if dot_seen do return 0, false // Multiple decimal points is invalid
            dot_seen = true
        } else if c >= '0' && c <= '9' {
            has_digits = true
            if dot_seen {
                decimals_count += 1
                if decimals_count <= scale {
                    accum = accum * 10 + i128(c - '0')
                }
                // Truncate decimals beyond scale
            } else {
                accum = accum * 10 + i128(c - '0')
            }
        } else {
            break // Break on whitespace or invalid char
        }
        idx += 1
    }
    
    if !has_digits {
        return 0, false
    }
    
    // Skip trailing whitespace and check for invalid chars
    for idx < len(s) {
        c := s[idx]
        if c != ' ' && c != '\t' && c != '\r' && c != '\n' {
            return 0, false
        }
        idx += 1
    }
    
    // Pad with zeros if input has fewer decimal digits than the scale
    for decimals_count < scale {
        accum *= 10
        decimals_count += 1
    }
    
    return neg ? -accum : accum, true
}

// i128_to_biginteger_bytes serializes a 128-bit unscaled integer into a big-endian two's-complement
// byte array matching Java's java.math.BigInteger.toByteArray().
i128_to_biginteger_bytes :: proc(val: i128, buf: []u8) -> (byte_count: int) {
    temp := val
    
    // Extract bytes from least-significant to most-significant
    byte_buf: [16]u8
    for i in 0..<16 {
        byte_buf[15 - i] = u8(temp & 0xFF)
        temp >>= 8
    }
    
    // Determine the minimum bytes required for two's complement
    // (Skipping redundant leading 0x00 or 0xFF sign-extension bytes)
    sign_byte := u8(val < 0 ? 0xFF : 0x00)
    start_idx := 0
    for start_idx < 16 {
        if byte_buf[start_idx] != sign_byte {
            break
        }
        start_idx += 1
    }
    
    if start_idx == 16 {
        buf[0] = 0
        return 1
    }
    
    // Check if the MSB of the sliced byte array matches the sign of val.
    // If not, we must back up by 1 byte to include a sign extension byte.
    msb_set := (byte_buf[start_idx] & 0x80) != 0
    is_negative := val < 0
    if msb_set != is_negative {
        if start_idx > 0 {
            start_idx -= 1
        }
    }
    
    length := 16 - start_idx
    copy(buf[:length], byte_buf[start_idx:])
    return length
}
