package fixdatetime

// Supported format strings for date and timestamp parsing.
//
// Date formats:
//   "yyyy-MM-dd"      — ISO date:            2026-05-23
//   "yyyyMMdd"        — compact date:         20260523
//   "MM/dd/yyyy"      — US slash date:        05/23/2026
//
// Timestamp formats (date portion uses yyyy-MM-dd):
//   "yyyy-MM-dd HH:mm:ss"       — ISO datetime without fractional seconds
//   "yyyy-MM-dd HH:mm:ss.SSS"   — ISO datetime with milliseconds
//   "yyyy-MM-dd'T'HH:mm:ss"     — ISO 8601 / RFC 3339 without TZ offset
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
@(private)
micros_from_civil_hms :: proc(y, m, d, h, min, s, millis: i32) -> i64 {
    days := i64(days_from_civil(y, m, d))
    return days * 86400_000_000 +
           i64(h)      * 3600_000_000 +
           i64(min)    *   60_000_000 +
           i64(s)      *    1_000_000 +
           i64(millis) *        1_000
}

// ---- low-level digit helpers -----------------------------------------------

@(private)
is_digit :: #force_inline proc(c: u8) -> bool {
    return c >= '0' && c <= '9'
}

// parse2d reads exactly 2 ASCII decimal digits at s[pos], s[pos+1].
@(private)
parse2d :: proc(s: []u8, pos: int) -> (val: i32, ok: bool) {
    if pos + 1 >= len(s) do return 0, false
    a, b := s[pos], s[pos+1]
    if !is_digit(a) || !is_digit(b) do return 0, false
    return i32(a-'0')*10 + i32(b-'0'), true
}

// parse4d reads exactly 4 ASCII decimal digits starting at s[pos].
@(private)
parse4d :: proc(s: []u8, pos: int) -> (val: i32, ok: bool) {
    if pos + 3 >= len(s) do return 0, false
    a, b, c, d := s[pos], s[pos+1], s[pos+2], s[pos+3]
    if !is_digit(a) || !is_digit(b) || !is_digit(c) || !is_digit(d) do return 0, false
    return i32(a-'0')*1000 + i32(b-'0')*100 + i32(c-'0')*10 + i32(d-'0'), true
}

// ---- public API ------------------------------------------------------------

// parse_date parses a date string according to the given format and returns
// the number of days since 1970-01-01 (epoch days, as stored by Spark DateType).
//
// Supported formats:
//   "yyyy-MM-dd"   — e.g. "2026-05-23"
//   "yyyyMMdd"     — e.g. "20260523"
//   "MM/dd/yyyy"   — e.g. "05/23/2026"
//
// Returns ok=false on malformed input or unsupported format.
parse_date :: proc(s: []u8, format: []u8) -> (days: i32, ok: bool) {
    fs := string(format)
    switch fs {
    case "yyyy-MM-dd":
        // Expect exactly 10 bytes: "yyyy-MM-dd"
        if len(s) != 10 do return 0, false
        year, ok1   := parse4d(s, 0)
        if !ok1 || s[4] != '-' do return 0, false
        month, ok2  := parse2d(s, 5)
        if !ok2 || s[7] != '-' do return 0, false
        day, ok3    := parse2d(s, 8)
        if !ok3 do return 0, false
        if month < 1 || month > 12 || day < 1 || day > 31 do return 0, false
        return days_from_civil(year, month, day), true

    case "yyyyMMdd":
        // Expect exactly 8 bytes: "yyyyMMdd"
        if len(s) != 8 do return 0, false
        year, ok1   := parse4d(s, 0)
        if !ok1 do return 0, false
        month, ok2  := parse2d(s, 4)
        if !ok2 do return 0, false
        day, ok3    := parse2d(s, 6)
        if !ok3 do return 0, false
        if month < 1 || month > 12 || day < 1 || day > 31 do return 0, false
        return days_from_civil(year, month, day), true

    case "MM/dd/yyyy":
        // Expect exactly 10 bytes: "MM/dd/yyyy"
        if len(s) != 10 do return 0, false
        month, ok1  := parse2d(s, 0)
        if !ok1 || s[2] != '/' do return 0, false
        day, ok2    := parse2d(s, 3)
        if !ok2 || s[5] != '/' do return 0, false
        year, ok3   := parse4d(s, 6)
        if !ok3 do return 0, false
        if month < 1 || month > 12 || day < 1 || day > 31 do return 0, false
        return days_from_civil(year, month, day), true
    }
    return 0, false
}

// parse_timestamp parses a timestamp string according to the given format and
// returns microseconds since 1970-01-01T00:00:00Z (as stored by Spark TimestampType).
//
// Supported formats:
//   "yyyy-MM-dd HH:mm:ss"       — e.g. "2026-05-23 14:30:00"
//   "yyyy-MM-dd HH:mm:ss.SSS"   — e.g. "2026-05-23 14:30:00.123"
//   "yyyy-MM-dd'T'HH:mm:ss"     — e.g. "2026-05-23T14:30:00"
//
// Returns ok=false on malformed input or unsupported format.
parse_timestamp :: proc(s: []u8, format: []u8) -> (micros: i64, ok: bool) {
    fs := string(format)
    switch fs {
    case "yyyy-MM-dd HH:mm:ss":
        // Expect exactly 19 bytes
        if len(s) != 19 do return 0, false
        return parse_datetime_space_sep(s, false)

    case "yyyy-MM-dd HH:mm:ss.SSS":
        // Expect exactly 23 bytes
        if len(s) != 23 do return 0, false
        return parse_datetime_millis(s)

    case "yyyy-MM-dd'T'HH:mm:ss":
        // Expect exactly 19 bytes with 'T' separator
        if len(s) != 19 do return 0, false
        return parse_datetime_t_sep(s)
    }
    return 0, false
}

// ---- internal timestamp parsers -------------------------------------------

// parse_date_part parses "yyyy-MM-dd" from s[0:10], returns (year, month, day, ok).
@(private)
parse_date_part :: proc(s: []u8) -> (year, month, day: i32, ok: bool) {
    if len(s) < 10 do return 0, 0, 0, false
    y, ok1  := parse4d(s, 0)
    if !ok1 || s[4] != '-' do return 0, 0, 0, false
    mo, ok2 := parse2d(s, 5)
    if !ok2 || s[7] != '-' do return 0, 0, 0, false
    d, ok3  := parse2d(s, 8)
    if !ok3 do return 0, 0, 0, false
    if mo < 1 || mo > 12 || d < 1 || d > 31 do return 0, 0, 0, false
    return y, mo, d, true
}

// parse_time_part parses "HH:mm:ss" from s[0:8], returns (h, min, sec, ok).
@(private)
parse_time_part :: proc(s: []u8) -> (h, min, sec: i32, ok: bool) {
    if len(s) < 8 do return 0, 0, 0, false
    hh, ok1 := parse2d(s, 0)
    if !ok1 || s[2] != ':' do return 0, 0, 0, false
    mm, ok2 := parse2d(s, 3)
    if !ok2 || s[5] != ':' do return 0, 0, 0, false
    ss, ok3 := parse2d(s, 6)
    if !ok3 do return 0, 0, 0, false
    if hh > 23 || mm > 59 || ss > 60 do return 0, 0, 0, false
    return hh, mm, ss, true
}

// parse_datetime_space_sep handles "yyyy-MM-dd HH:mm:ss" (exactly 19 bytes).
@(private)
parse_datetime_space_sep :: proc(s: []u8, _has_millis: bool) -> (micros: i64, ok: bool) {
    year, month, day, ok1 := parse_date_part(s)
    if !ok1 do return 0, false
    if s[10] != ' ' do return 0, false
    h, min, sec, ok2 := parse_time_part(s[11:])
    if !ok2 do return 0, false
    return micros_from_civil_hms(year, month, day, h, min, sec, 0), true
}

// parse_datetime_millis handles "yyyy-MM-dd HH:mm:ss.SSS" (exactly 23 bytes).
@(private)
parse_datetime_millis :: proc(s: []u8) -> (micros: i64, ok: bool) {
    year, month, day, ok1 := parse_date_part(s)
    if !ok1 do return 0, false
    if s[10] != ' ' do return 0, false
    h, min, sec, ok2 := parse_time_part(s[11:])
    if !ok2 do return 0, false
    if s[19] != '.' do return 0, false
    // Parse 3 digits of milliseconds
    if len(s) < 23 do return 0, false
    a, b, c := s[20], s[21], s[22]
    if !is_digit(a) || !is_digit(b) || !is_digit(c) do return 0, false
    millis := i32(a-'0')*100 + i32(b-'0')*10 + i32(c-'0')
    return micros_from_civil_hms(year, month, day, h, min, sec, millis), true
}

// parse_datetime_t_sep handles "yyyy-MM-dd'T'HH:mm:ss" (exactly 19 bytes, 'T' separator).
@(private)
parse_datetime_t_sep :: proc(s: []u8) -> (micros: i64, ok: bool) {
    year, month, day, ok1 := parse_date_part(s)
    if !ok1 do return 0, false
    if s[10] != 'T' do return 0, false
    h, min, sec, ok2 := parse_time_part(s[11:])
    if !ok2 do return 0, false
    return micros_from_civil_hms(year, month, day, h, min, sec, 0), true
}
