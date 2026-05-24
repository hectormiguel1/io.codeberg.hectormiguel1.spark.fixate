package fixdatetime

// General fixed-width date/time pattern interpreter.
//
// parse_date / parse_timestamp accept any well-formed fixed-width pattern built
// from the following Java-DateTimeFormatter-style tokens (the subset meaningful
// for zero-padded, fixed-width fields):
//
//   y / u   Year. Run length = number of input digits to read. `yyyy`/`uuuu`
//           read 4 digits; `yy`/`uu` read 2 digits and map to 2000+yy. `u` is
//           treated identically to `y` for parsing.
//   M       Month. `MM` reads exactly 2 digits; a single `M` reads 1–2 digits
//           (greedy, stopping at a non-digit or the next literal).
//   d       Day.   `dd` reads exactly 2 digits; a single `d` reads 1–2 digits.
//           If the pattern contains no day token, the day defaults to 1
//           (so `yyyyMM` / `uuuuMM` are valid month-precision dates).
//   H       Hour of day 0–23.   `HH` two digits, `H` one or two.
//   m       Minute 0–59.        `mm` / `m`.
//   s       Second 0–59.        `ss` / `s`. If no time tokens are present the
//           time defaults to 00:00:00.
//   S       Fraction of second. Run length = digits read; the value is scaled
//           to microseconds (e.g. `SSS` milliseconds → ×1000; 1–6 `S`
//           supported, scaled to the 6-digit micro value).
//   X       Zone offset, read from the input (parse_timestamp only):
//             `X`   → `Z` or sign+HH        (e.g. +05, -06, Z)
//             `XX`  → `Z` or sign+HHMM      (e.g. +0530, Z)
//             `XXX` → `Z` or sign+HH:MM     (e.g. +05:30, Z)
//           The produced instant is wallclock − offset_seconds (`Z` → 0). For
//           parse_date the offset is parsed/matched but has no effect.
//
//   Constant-offset suffix: the caller may append `\x00TZ<signed-decimal-seconds>`
//   to the format bytes (e.g. `"yyyy-MM-dd HH:mm:ss" + "\x00TZ-21600"`). The
//   pattern is then only the bytes before the `\x00`, and — if NO in-pattern
//   offset token fired — the constant offset is subtracted from the wall-clock.
//   An in-pattern offset token always wins over the suffix.
//
//   Literals: any non-pattern byte in the format (`-`, `/`, `:`, ` `, `.`, …)
//             must match the corresponding input byte exactly.
//   Quotes:   single-quoted text such as `'T'` matches the literal contents
//             verbatim (e.g. the `yyyy-MM-dd'T'HH:mm:ss` pattern). `''` matches
//             a single literal apostrophe.
//
// The whole input must be consumed and every field validated; any mismatch,
// non-digit where a digit is required, out-of-range component, or leftover
// input causes a return of ok=false.
//
// When format is empty the caller falls back to integer epoch parsing.

// days_from_civil returns the number of days since the Unix epoch (1970-01-01)
// for a proleptic Gregorian calendar date.  Uses Howard Hinnant's algorithm.
// No range checks; caller guarantees valid calendar values.
@(private)
days_from_civil :: proc(y, m, d: i32) -> i32 {
    yy := y - (m <= 2 ? 1 : 0)
    era := (yy >= 0 ? yy : yy - 399) / 400
    yoe := yy - era * 400                                     // [0, 399]
    doy := (153 * (m + (m > 2 ? -3 : 9)) + 2) / 5 + d - 1   // [0, 365]
    doe := yoe * 365 + yoe / 4 - yoe / 100 + doy             // [0, 146096]
    return era * 146097 + doe - 719468
}

// micros_from_civil_hms returns microseconds since Unix epoch for the given
// date and time components (no timezone conversion — treats input as UTC).
// `micros_frac` is the sub-second part already scaled to microseconds [0,999999].
@(private)
micros_from_civil_hms :: proc(y, m, d, h, min, s, micros_frac: i32) -> i64 {
    days := i64(days_from_civil(y, m, d))
    return days * 86400_000_000 +
           i64(h)           * 3600_000_000 +
           i64(min)         *   60_000_000 +
           i64(s)           *    1_000_000 +
           i64(micros_frac)
}

// ---- low-level digit helpers -----------------------------------------------

@(private)
is_digit :: #force_inline proc(c: u8) -> bool {
    return c >= '0' && c <= '9'
}

// is_leap reports whether `y` is a Gregorian leap year.
@(private)
is_leap :: #force_inline proc(y: i32) -> bool {
    return (y % 4 == 0) && (y % 100 != 0 || y % 400 == 0)
}

// days_in_month returns the number of days in month `m` (1–12) of year `y`.
// Returns 0 for an out-of-range month.
@(private)
days_in_month :: proc(y, m: i32) -> i32 {
    switch m {
    case 1, 3, 5, 7, 8, 10, 12: return 31
    case 4, 6, 9, 11:           return 30
    case 2:                     return is_leap(y) ? 29 : 28
    }
    return 0
}

// ---- generic pattern interpreter -------------------------------------------

// Parsed calendar/clock components produced by interpret_pattern.
@(private)
DateTimeParts :: struct {
    year:    i32,
    month:   i32,
    day:     i32,
    hour:    i32,
    minute:  i32,
    second:  i32,
    micros:  i32,  // sub-second fraction scaled to microseconds [0, 999999]
    // Zone offset in seconds parsed from an in-pattern offset token (X/XX/XXX).
    // off_present is true when such a token fired; the produced instant is then
    // wallclock − off_seconds. When no offset token is present off_present is
    // false and a const TZ suffix (if any) is applied instead.
    off_seconds:  i32,
    off_present:  bool,
}

// read_digits reads up to `max_len` decimal digits from s starting at *pos,
// requiring at least `min_len`. Advances *pos past the digits consumed.
@(private)
read_digits :: proc(s: []u8, pos: ^int, min_len, max_len: int) -> (val: i32, ok: bool) {
    start := pos^
    n := 0
    v: i32 = 0
    for pos^ < len(s) && n < max_len && is_digit(s[pos^]) {
        v = v * 10 + i32(s[pos^] - '0')
        pos^ += 1
        n += 1
    }
    if n < min_len {
        pos^ = start
        return 0, false
    }
    return v, true
}

// interpret_pattern walks `format` and `s` together, reading fields and matching
// literals. Time fields default to zero; if no day token appears the day
// defaults to 1. Validates every component and requires the entire input to be
// consumed. The full set of components is always parsed; parse_date simply
// ignores the time portion while parse_timestamp uses it.
@(private)
interpret_pattern :: proc(s: []u8, format: []u8) -> (parts: DateTimeParts, ok: bool) {
    p := DateTimeParts{
        year   = 0,
        month  = 1,
        day    = 1,
        hour   = 0,
        minute = 0,
        second = 0,
        micros = 0,
    }

    fi := 0      // index into format
    si := 0      // index into input

    for fi < len(format) {
        c := format[fi]
        switch c {
        case 'y', 'u':
            // Year: count the run length.
            run := 0
            for fi < len(format) && (format[fi] == 'y' || format[fi] == 'u') {
                fi += 1
                run += 1
            }
            if run == 2 {
                v, k := read_digits(s, &si, 2, 2)
                if !k do return p, false
                p.year = 2000 + v
            } else {
                // Read exactly `run` digits (4 for yyyy, etc.).
                v, k := read_digits(s, &si, run, run)
                if !k do return p, false
                p.year = v
            }

        case 'M':
            run := 0
            for fi < len(format) && format[fi] == 'M' {
                fi += 1
                run += 1
            }
            minl := run >= 2 ? 2 : 1
            v, k := read_digits(s, &si, minl, 2)
            if !k do return p, false
            p.month = v

        case 'd':
            run := 0
            for fi < len(format) && format[fi] == 'd' {
                fi += 1
                run += 1
            }
            minl := run >= 2 ? 2 : 1
            v, k := read_digits(s, &si, minl, 2)
            if !k do return p, false
            p.day = v

        case 'H':
            run := 0
            for fi < len(format) && format[fi] == 'H' {
                fi += 1
                run += 1
            }
            minl := run >= 2 ? 2 : 1
            v, k := read_digits(s, &si, minl, 2)
            if !k do return p, false
            p.hour = v

        case 'm':
            run := 0
            for fi < len(format) && format[fi] == 'm' {
                fi += 1
                run += 1
            }
            minl := run >= 2 ? 2 : 1
            v, k := read_digits(s, &si, minl, 2)
            if !k do return p, false
            p.minute = v

        case 's':
            run := 0
            for fi < len(format) && format[fi] == 's' {
                fi += 1
                run += 1
            }
            minl := run >= 2 ? 2 : 1
            v, k := read_digits(s, &si, minl, 2)
            if !k do return p, false
            p.second = v

        case 'S':
            run := 0
            for fi < len(format) && format[fi] == 'S' {
                fi += 1
                run += 1
            }
            // L7: a long `S...` run (≥10 digits) would overflow the i32 used to
            // read the value before scaling. We only need the first 6 fractional
            // digits (microsecond precision); read the value into an i32 from at
            // most 6 leading digits, then CONSUME (but ignore) any remaining
            // required digits so the input still has to supply exactly `run` of them.
            //   `keep` = digits that contribute to the value (≤6, never overflows i32)
            //   `skip` = trailing fractional digits consumed but discarded
            keep := run
            if keep > 6 do keep = 6
            v, k := read_digits(s, &si, keep, keep)
            if !k do return p, false
            // Consume the remaining (run - keep) fractional digits; they must be
            // present and decimal, but do not affect the microsecond value.
            if run > keep {
                _, k2 := read_digits(s, &si, run - keep, run - keep)
                if !k2 do return p, false
            }
            // Scale the `keep`-digit value (1..6 digits) up to a 6-digit micro value.
            scaled := v
            for i := keep; i < 6; i += 1 {
                scaled *= 10
            }
            p.micros = scaled

        case 'X':
            // Zone-offset token (Java-style):
            //   X   → `Z` or sign+HH        (e.g. +05, -06, Z)
            //   XX  → `Z` or sign+HHMM      (e.g. +0530, Z)
            //   XXX → `Z` or sign+HH:MM     (e.g. +05:30, Z)
            run := 0
            for fi < len(format) && format[fi] == 'X' {
                fi += 1
                run += 1
            }
            if si >= len(s) do return p, false
            if s[si] == 'Z' {
                si += 1
                p.off_seconds = 0
                p.off_present = true
            } else {
                sign: i32 = 1
                if s[si] == '+' {
                    sign = 1
                } else if s[si] == '-' {
                    sign = -1
                } else {
                    return p, false
                }
                si += 1
                hh, hk := read_digits(s, &si, 2, 2)
                if !hk do return p, false
                mm: i32 = 0
                if run >= 2 {
                    // Optional ':' before minutes for XXX.
                    if run >= 3 {
                        if si >= len(s) || s[si] != ':' do return p, false
                        si += 1
                    }
                    v, mk := read_digits(s, &si, 2, 2)
                    if !mk do return p, false
                    mm = v
                }
                if hh > 23 || mm > 59 do return p, false
                p.off_seconds = sign * (hh * 3600 + mm * 60)
                p.off_present = true
            }

        case '\'':
            // Quoted literal. `''` is an escaped apostrophe.
            fi += 1
            if fi < len(format) && format[fi] == '\'' {
                // Escaped apostrophe: match a literal '.
                if si >= len(s) || s[si] != '\'' do return p, false
                si += 1
                fi += 1
            } else {
                for fi < len(format) && format[fi] != '\'' {
                    if si >= len(s) || s[si] != format[fi] do return p, false
                    si += 1
                    fi += 1
                }
                if fi >= len(format) do return p, false  // unterminated quote
                fi += 1  // skip closing quote
            }

        case:
            // Literal character: must match input exactly.
            if si >= len(s) || s[si] != c do return p, false
            si += 1
            fi += 1
        }
    }

    // Entire input must be consumed.
    if si != len(s) do return p, false

    // Validate components. (Day defaults to 1 when no day token is present.)
    if p.month < 1 || p.month > 12 do return p, false
    if p.day < 1 || p.day > days_in_month(p.year, p.month) do return p, false
    if p.hour > 23 || p.minute > 59 || p.second > 59 do return p, false

    return p, true
}

// split_tz_suffix detects a `\x00TZ<signed-decimal-seconds>` marker appended to
// the format bytes. When present, it returns the format bytes BEFORE the `\x00`
// and the parsed constant offset in seconds. The Scala side only appends this
// suffix when the format has no in-pattern offset token, so a constant offset
// and an in-pattern offset never legitimately coexist. Malformed suffixes are
// ignored (const offset 0, has_const=false) so parsing degrades to UTC rather
// than failing outright.
@(private)
split_tz_suffix :: proc(format: []u8) -> (fmt: []u8, const_off_seconds: i32, has_const: bool) {
    // Find a NUL byte.
    nul := -1
    for i := 0; i < len(format); i += 1 {
        if format[i] == 0 {
            nul = i
            break
        }
    }
    if nul < 0 do return format, 0, false

    body := format[:nul]
    rest := format[nul + 1:]
    // Expect "TZ" prefix on the suffix.
    if len(rest) < 3 || rest[0] != 'T' || rest[1] != 'Z' {
        // Unknown suffix: strip it defensively, no const offset.
        return body, 0, false
    }
    num := rest[2:]
    // Parse a signed decimal integer.
    idx := 0
    sign: i32 = 1
    if num[0] == '-' {
        sign = -1
        idx = 1
    } else if num[0] == '+' {
        sign = 1
        idx = 1
    }
    if idx >= len(num) do return body, 0, false
    v: i32 = 0
    saw := false
    for idx < len(num) {
        if !is_digit(num[idx]) do return body, 0, false
        v = v * 10 + i32(num[idx] - '0')
        idx += 1
        saw = true
    }
    if !saw do return body, 0, false
    return body, sign * v, true
}

// ---- public API ------------------------------------------------------------

// parse_date parses a date string according to the given fixed-width pattern
// and returns the number of days since 1970-01-01 (epoch days, as stored by
// Spark DateType). Time tokens, if present in the pattern, are matched but do
// not affect the result. Returns ok=false on malformed input or any invalid
// calendar value (see the package comment for supported tokens).
parse_date :: proc(s: []u8, format: []u8) -> (days: i32, ok: bool) {
    if len(format) == 0 do return 0, false
    // DateType is timezone-independent. Defensively strip a `\x00TZ` suffix if
    // one was ever appended (normally it is not, for DateType).
    fmt, _, _ := split_tz_suffix(format)
    if len(fmt) == 0 do return 0, false
    p, k := interpret_pattern(s, fmt)
    if !k do return 0, false
    return days_from_civil(p.year, p.month, p.day), true
}

// parse_timestamp parses a timestamp string according to the given fixed-width
// pattern and returns microseconds since 1970-01-01T00:00:00Z (as stored by
// Spark TimestampType). Missing time tokens default to 00:00:00 and a missing
// day token defaults to day 1. Returns ok=false on malformed input or any
// invalid calendar/clock value.
parse_timestamp :: proc(s: []u8, format: []u8) -> (micros: i64, ok: bool) {
    if len(format) == 0 do return 0, false
    // Detect a constant-offset `\x00TZ<seconds>` suffix and interpret only the
    // bytes before the NUL as the pattern.
    fmt, const_off, has_const := split_tz_suffix(format)
    if len(fmt) == 0 do return 0, false
    p, k := interpret_pattern(s, fmt)
    if !k do return 0, false
    wall := micros_from_civil_hms(p.year, p.month, p.day, p.hour, p.minute, p.second, p.micros)
    // Resolution order: an in-pattern offset token wins; otherwise a constant
    // TZ-suffix offset applies; otherwise the wall-clock is treated as UTC.
    if p.off_present {
        wall -= i64(p.off_seconds) * 1_000_000
    } else if has_const {
        wall -= i64(const_off) * 1_000_000
    }
    return wall, true
}
