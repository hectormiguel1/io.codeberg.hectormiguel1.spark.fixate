package fixdatetime

import "core:mem"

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
    // h/min/s are pre-validated (<=23/59/59) before this call, so the seconds-of-day fits
    // i32 (max 86399 < 2^31). Computing it in i32 and doing ONE i64 multiply folds the three
    // i64 imuls (h*3600e6 + min*60e6 + s*1e6) into one — a pure integer identity (distributive).
    sec_of_day := h * 3600 + min * 60 + s
    return days * 86400_000_000 + i64(sec_of_day) * 1_000_000 + i64(micros_frac)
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
read_digits :: #force_inline proc(s: []u8, pos: ^int, min_len, max_len: int) -> (val: i32, ok: bool) {
    start := pos^
    n := 0
    v: i32 = 0
    for pos^ < len(s) && n < max_len && is_digit(s[pos^]) {
        // E4: overflow-guard the i32 accumulator (mirrors the L7 S-token cap).
        // A pathological digit run (e.g. a 10-digit `yyyyyyyyyy` year) would
        // otherwise overflow i32 silently and yield a garbage value; reject it.
        d := i32(s[pos^] - '0')
        if v > (max(i32) - d) / 10 {
            pos^ = start
            return 0, false
        }
        v = v * 10 + d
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
            // Year: count the run length. Track whether the run uses the `y`
            // (year-of-era) token vs `u` (proleptic ISO year): C4 — year-of-era
            // has no year 0, so `yyyy` must REJECT 0000, while `uuuu` accepts it.
            run := 0
            is_year_of_era := false
            for fi < len(format) && (format[fi] == 'y' || format[fi] == 'u') {
                if format[fi] == 'y' do is_year_of_era = true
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
            // C4: the year-of-era form (`y`) has no year 0 (proleptic 0 == 1 BCE,
            // which requires an era token the engine does not support). Reject 0.
            if is_year_of_era && p.year == 0 do return p, false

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

// ---- precompiled format program (hot path) ---------------------------------
//
// interpret_pattern above re-walks the format string byte-by-byte on EVERY value, run-
// counting each token. For columns whose format is fixed for the whole job that work is
// identical every time, so it is hoisted: compile_format walks the format ONCE at
// schedule-build time into a flat []FormatOp program, and interpret_program consumes the
// precompiled ops. interpret_program is a faithful op-by-op mirror of interpret_pattern —
// the parity test (test_datetime_compiled_parity) sweeps both over the full token set and
// asserts bit-identical results.

// FormatOpKind tags one precompiled token.
FormatOpKind :: enum u8 {
    Year,       // run digits; is_year_of_era set when any 'y' (not 'u') appeared
    Field,      // M/d/H/m/s — min_len in `run` (1 or 2), max 2 digits, stored into `target`
    Fraction,   // S run: keep = min(run,6), skip = run-keep
    Offset,     // X run (1..3)
    Literal,    // match lit_len bytes from the program's literal buffer at lit_off
}

// FieldTarget selects which DateTimeParts component a .Field op writes.
FieldTarget :: enum u8 { Month, Day, Hour, Minute, Second }

// FormatOp is one precompiled token. `run` carries the token run length (Year digit count,
// Offset run, Fraction run) or the min-len for a .Field op. lit_off/lit_len index the
// program's literal buffer for .Literal ops.
FormatOp :: struct {
    kind:           FormatOpKind,
    is_year_of_era: bool,
    target:         FieldTarget,
    run:            u16,
    lit_off:        u16,
    lit_len:        u16,
}

// FastKind tags a FormatProgram whose op list exactly matches one of a small set of common
// fixed templates. When set (!= .None), interpret_program dispatches to a dedicated inline
// parser that reads the fixed byte positions directly, skipping the op-dispatch loop. The
// inline parser is a byte-identical specialization of interpret_program for that template
// (same digit-range checks, same calendar validation, same year-of-era-rejects-0 guard);
// any input it cannot prove valid is rejected exactly as the generic loop would reject it.
// `era` variants are year-of-era (`yyyy`, rejects year 0); `prol` are proleptic (`uuuu`).
FastKind :: enum u8 {
    None,
    Ymd_dash_era,        // yyyy-MM-dd
    Ymd_dash_prol,       // uuuu-MM-dd
    Ymd_hms_dash_era,    // yyyy-MM-dd HH:mm:ss
    Ymd_hms_dash_prol,   // uuuu-MM-dd HH:mm:ss
    Ymd_compact_era,     // yyyyMMdd
    Ymd_compact_prol,    // uuuuMMdd
    Ymd_hms_compact_era, // yyyyMMddHHmmss
    Ymd_hms_compact_prol,// uuuuMMddHHmmss
    Ymd_hms_frac_dash_era,    // yyyy-MM-dd HH:mm:ss.SSS  (3-digit fraction)
    Ymd_hms_frac_dash_prol,   // uuuu-MM-dd HH:mm:ss.SSS
    Ymd_hms_frac_compact_era, // yyyyMMddHHmmssSSS
    Ymd_hms_frac_compact_prol,// uuuuMMddHHmmssSSS
}

// FormatProgram is the compiled form of one date/timestamp format: the op list, the packed
// literal bytes the .Literal ops reference, and the resolved constant-TZ suffix (if any).
FormatProgram :: struct {
    ops:               []FormatOp,
    lit_buf:           []u8,
    const_off_seconds: i32,
    has_const:         bool,
    fast_kind:         FastKind,
}

// compile_format walks `format` once (after stripping a `\x00TZ` suffix) and emits the
// precompiled op program. Returns ok=false only on allocation failure or an unterminated
// quote (the same structural reject interpret_pattern makes at parse time). Token-level
// validation (digit/range checks) stays in interpret_program so results match exactly.
compile_format :: proc(format: []u8, allocator: mem.Allocator) -> (prog: FormatProgram, ok: bool) {
    fmt_body, const_off, has_const := split_tz_suffix(format)
    prog.const_off_seconds = const_off
    prog.has_const = has_const
    if len(fmt_body) == 0 do return prog, false

    // Worst case: one op and one literal byte per format byte.
    ops := make([dynamic]FormatOp, 0, len(fmt_body), allocator)
    lit := make([dynamic]u8, 0, len(fmt_body), allocator)

    fi := 0
    for fi < len(fmt_body) {
        c := fmt_body[fi]
        switch c {
        case 'y', 'u':
            run := 0
            is_year_of_era := false
            for fi < len(fmt_body) && (fmt_body[fi] == 'y' || fmt_body[fi] == 'u') {
                if fmt_body[fi] == 'y' do is_year_of_era = true
                fi += 1
                run += 1
            }
            append(&ops, FormatOp{kind = .Year, is_year_of_era = is_year_of_era, run = u16(run)})
        case 'M', 'd', 'H', 'm', 's':
            run := 0
            for fi < len(fmt_body) && fmt_body[fi] == c {
                fi += 1
                run += 1
            }
            tgt: FieldTarget
            switch c {
            case 'M': tgt = .Month
            case 'd': tgt = .Day
            case 'H': tgt = .Hour
            case 'm': tgt = .Minute
            case 's': tgt = .Second
            }
            append(&ops, FormatOp{kind = .Field, target = tgt, run = u16(run >= 2 ? 2 : 1)})
        case 'S':
            run := 0
            for fi < len(fmt_body) && fmt_body[fi] == 'S' {
                fi += 1
                run += 1
            }
            append(&ops, FormatOp{kind = .Fraction, run = u16(run)})
        case 'X':
            run := 0
            for fi < len(fmt_body) && fmt_body[fi] == 'X' {
                fi += 1
                run += 1
            }
            append(&ops, FormatOp{kind = .Offset, run = u16(run)})
        case '\'':
            fi += 1
            if fi < len(fmt_body) && fmt_body[fi] == '\'' {
                // Escaped apostrophe: a single literal '.
                off := len(lit)
                append(&lit, '\'')
                append(&ops, FormatOp{kind = .Literal, lit_off = u16(off), lit_len = 1})
                fi += 1
            } else {
                off := len(lit)
                for fi < len(fmt_body) && fmt_body[fi] != '\'' {
                    append(&lit, fmt_body[fi])
                    fi += 1
                }
                if fi >= len(fmt_body) do return prog, false   // unterminated quote
                append(&ops, FormatOp{kind = .Literal, lit_off = u16(off), lit_len = u16(len(lit) - off)})
                fi += 1   // skip closing quote
            }
        case:
            off := len(lit)
            append(&lit, c)
            append(&ops, FormatOp{kind = .Literal, lit_off = u16(off), lit_len = 1})
            fi += 1
        }
    }

    prog.ops = ops[:]
    prog.lit_buf = lit[:]
    prog.fast_kind = fingerprint_fast_kind(ops[:], lit[:])
    return prog, true
}

// fingerprint_fast_kind recognizes the op programs of a small set of common fixed templates
// and returns the matching FastKind (or .None). The match is structural against the compiled
// op list: the inline fast parsers assume EXACTLY this op shape, so the fingerprint must be
// exact. Any program that does not match drops to .None and uses the generic op-dispatch loop.
@(private)
fingerprint_fast_kind :: proc(ops: []FormatOp, lit: []u8) -> FastKind {
    // Helpers reading a compiled op without allocating.
    is_year4 :: proc(op: FormatOp, era: bool) -> bool {
        return op.kind == .Year && op.run == 4 && op.is_year_of_era == era
    }
    is_field2 :: proc(op: FormatOp, tgt: FieldTarget) -> bool {
        return op.kind == .Field && op.run == 2 && op.target == tgt
    }
    // A .Literal op covering exactly one byte equal to `b`.
    is_lit1 :: proc(op: FormatOp, lit: []u8, b: u8) -> bool {
        return op.kind == .Literal && op.lit_len == 1 && int(op.lit_off) < len(lit) && lit[op.lit_off] == b
    }
    // A .Fraction op of exactly `n` digits (the inline frac parsers assume run==3).
    is_frac :: proc(op: FormatOp, n: u16) -> bool {
        return op.kind == .Fraction && op.run == n
    }

    switch len(ops) {
    case 3:
        // yyyyMMdd / uuuuMMdd
        if is_field2(ops[1], .Month) && is_field2(ops[2], .Day) {
            if is_year4(ops[0], true)  do return .Ymd_compact_era
            if is_year4(ops[0], false) do return .Ymd_compact_prol
        }
    case 5:
        // yyyy-MM-dd / uuuu-MM-dd : Year4, '-', Field(Month), '-', Field(Day)
        if is_lit1(ops[1], lit, '-') && is_field2(ops[2], .Month) &&
           is_lit1(ops[3], lit, '-') && is_field2(ops[4], .Day) {
            if is_year4(ops[0], true)  do return .Ymd_dash_era
            if is_year4(ops[0], false) do return .Ymd_dash_prol
        }
    case 6:
        // yyyyMMddHHmmss / uuuuMMddHHmmss
        if is_field2(ops[1], .Month) && is_field2(ops[2], .Day) &&
           is_field2(ops[3], .Hour) && is_field2(ops[4], .Minute) && is_field2(ops[5], .Second) {
            if is_year4(ops[0], true)  do return .Ymd_hms_compact_era
            if is_year4(ops[0], false) do return .Ymd_hms_compact_prol
        }
    case 7:
        // yyyyMMddHHmmssSSS / uuuuMMddHHmmssSSS (3-digit fraction)
        if is_field2(ops[1], .Month) && is_field2(ops[2], .Day) &&
           is_field2(ops[3], .Hour) && is_field2(ops[4], .Minute) && is_field2(ops[5], .Second) &&
           is_frac(ops[6], 3) {
            if is_year4(ops[0], true)  do return .Ymd_hms_frac_compact_era
            if is_year4(ops[0], false) do return .Ymd_hms_frac_compact_prol
        }
    case 11:
        // yyyy-MM-dd HH:mm:ss / uuuu-MM-dd HH:mm:ss
        if is_lit1(ops[1], lit, '-') && is_field2(ops[2], .Month) &&
           is_lit1(ops[3], lit, '-') && is_field2(ops[4], .Day) &&
           is_lit1(ops[5], lit, ' ') && is_field2(ops[6], .Hour) &&
           is_lit1(ops[7], lit, ':') && is_field2(ops[8], .Minute) &&
           is_lit1(ops[9], lit, ':') && is_field2(ops[10], .Second) {
            if is_year4(ops[0], true)  do return .Ymd_hms_dash_era
            if is_year4(ops[0], false) do return .Ymd_hms_dash_prol
        }
    case 13:
        // yyyy-MM-dd HH:mm:ss.SSS / uuuu-MM-dd HH:mm:ss.SSS (3-digit fraction)
        if is_lit1(ops[1], lit, '-') && is_field2(ops[2], .Month) &&
           is_lit1(ops[3], lit, '-') && is_field2(ops[4], .Day) &&
           is_lit1(ops[5], lit, ' ') && is_field2(ops[6], .Hour) &&
           is_lit1(ops[7], lit, ':') && is_field2(ops[8], .Minute) &&
           is_lit1(ops[9], lit, ':') && is_field2(ops[10], .Second) &&
           is_lit1(ops[11], lit, '.') && is_frac(ops[12], 3) {
            if is_year4(ops[0], true)  do return .Ymd_hms_frac_dash_era
            if is_year4(ops[0], false) do return .Ymd_hms_frac_dash_prol
        }
    }
    return .None
}

// ---- specialized inline fast parsers ---------------------------------------
//
// Each fast parser is a byte-identical specialization of interpret_program for one template.
// They read the fixed byte layout directly with per-byte unsigned digit-range checks and the
// same calendar validation interpret_program performs at the end. On ANY rejection they return
// ok=false (the caller then returns failure) — exactly the generic loop's behavior — so the
// fast path never produces a value the generic loop would have rejected.

// read2 reads exactly two ASCII digits at s[i], i+1 with a single unsigned range test each
// (identical to interpret_program's .Field op.run==2 inline path). Caller guarantees i+2<=len.
@(private)
read2 :: #force_inline proc(s: []u8, i: int) -> (v: i32, ok: bool) {
    d0 := i32(s[i]) - '0'
    d1 := i32(s[i + 1]) - '0'
    if u32(d0) > 9 || u32(d1) > 9 do return 0, false
    return d0 * 10 + d1, true
}

// read4 reads exactly four ASCII digits at s[i..i+4] as a year. 4 digits never overflow i32
// (max 9999), matching read_digits(run=4) for these templates. Caller guarantees i+4<=len.
@(private)
read4 :: #force_inline proc(s: []u8, i: int) -> (v: i32, ok: bool) {
    d0 := i32(s[i])     - '0'
    d1 := i32(s[i + 1]) - '0'
    d2 := i32(s[i + 2]) - '0'
    d3 := i32(s[i + 3]) - '0'
    if u32(d0) > 9 || u32(d1) > 9 || u32(d2) > 9 || u32(d3) > 9 do return 0, false
    return d0 * 1000 + d1 * 100 + d2 * 10 + d3, true
}

// read3millis reads exactly three ASCII digits (a `.SSS` millisecond fraction) and returns the
// value scaled to micros, byte-identical to interpret_program's .Fraction op for run==3:
// keep=min(3,6)=3, read three digits with read_digits(3,3), then scaled *= 10 for i in keep..<6
// (i.e. ×10×10 = ×1000). No trailing skip occurs because run==keep. Caller guarantees i+3<=len.
@(private)
read3millis :: #force_inline proc(s: []u8, i: int) -> (micros: i32, ok: bool) {
    d0 := i32(s[i])     - '0'
    d1 := i32(s[i + 1]) - '0'
    d2 := i32(s[i + 2]) - '0'
    if u32(d0) > 9 || u32(d1) > 9 || u32(d2) > 9 do return 0, false
    return (d0 * 100 + d1 * 10 + d2) * 1000, true
}

// interpret_fast dispatches to the template parser selected by prog.fast_kind, returning the
// same DateTimeParts/ok that interpret_program would. Only date components are produced for
// date-only templates (time defaults to 0); the timestamp templates fill HH:mm:ss too. Offset
// fields are never present in any fast template, so off_present stays false and the caller's
// const-TZ-suffix handling applies exactly as it does for the generic path.
@(private)
interpret_fast :: proc(s: []u8, kind: FastKind) -> (parts: DateTimeParts, ok: bool) {
    p := DateTimeParts{ year = 0, month = 1, day = 1, hour = 0, minute = 0, second = 0, micros = 0 }
    #no_bounds_check {
        switch kind {
        case .None:
            return p, false
        case .Ymd_dash_era, .Ymd_dash_prol:
            if len(s) != 10 do return p, false
            y, yk := read4(s, 0); if !yk do return p, false
            if s[4] != '-' do return p, false
            mo, mk := read2(s, 5); if !mk do return p, false
            if s[7] != '-' do return p, false
            d, dk := read2(s, 8); if !dk do return p, false
            p.year = y; p.month = mo; p.day = d
            if kind == .Ymd_dash_era && p.year == 0 do return p, false
        case .Ymd_compact_era, .Ymd_compact_prol:
            if len(s) != 8 do return p, false
            y, yk := read4(s, 0); if !yk do return p, false
            mo, mk := read2(s, 4); if !mk do return p, false
            d, dk := read2(s, 6); if !dk do return p, false
            p.year = y; p.month = mo; p.day = d
            if kind == .Ymd_compact_era && p.year == 0 do return p, false
        case .Ymd_hms_dash_era, .Ymd_hms_dash_prol:
            if len(s) != 19 do return p, false
            y, yk := read4(s, 0); if !yk do return p, false
            if s[4] != '-' do return p, false
            mo, mk := read2(s, 5); if !mk do return p, false
            if s[7] != '-' do return p, false
            d, dk := read2(s, 8); if !dk do return p, false
            if s[10] != ' ' do return p, false
            h, hk := read2(s, 11); if !hk do return p, false
            if s[13] != ':' do return p, false
            mi, mik := read2(s, 14); if !mik do return p, false
            if s[16] != ':' do return p, false
            se, sek := read2(s, 17); if !sek do return p, false
            p.year = y; p.month = mo; p.day = d; p.hour = h; p.minute = mi; p.second = se
            if kind == .Ymd_hms_dash_era && p.year == 0 do return p, false
        case .Ymd_hms_compact_era, .Ymd_hms_compact_prol:
            if len(s) != 14 do return p, false
            y, yk := read4(s, 0); if !yk do return p, false
            mo, mk := read2(s, 4); if !mk do return p, false
            d, dk := read2(s, 6); if !dk do return p, false
            h, hk := read2(s, 8); if !hk do return p, false
            mi, mik := read2(s, 10); if !mik do return p, false
            se, sek := read2(s, 12); if !sek do return p, false
            p.year = y; p.month = mo; p.day = d; p.hour = h; p.minute = mi; p.second = se
            if kind == .Ymd_hms_compact_era && p.year == 0 do return p, false
        case .Ymd_hms_frac_dash_era, .Ymd_hms_frac_dash_prol:
            if len(s) != 23 do return p, false
            y, yk := read4(s, 0); if !yk do return p, false
            if s[4] != '-' do return p, false
            mo, mk := read2(s, 5); if !mk do return p, false
            if s[7] != '-' do return p, false
            d, dk := read2(s, 8); if !dk do return p, false
            if s[10] != ' ' do return p, false
            h, hk := read2(s, 11); if !hk do return p, false
            if s[13] != ':' do return p, false
            mi, mik := read2(s, 14); if !mik do return p, false
            if s[16] != ':' do return p, false
            se, sek := read2(s, 17); if !sek do return p, false
            if s[19] != '.' do return p, false
            us, uk := read3millis(s, 20); if !uk do return p, false
            p.year = y; p.month = mo; p.day = d; p.hour = h; p.minute = mi; p.second = se; p.micros = us
            if kind == .Ymd_hms_frac_dash_era && p.year == 0 do return p, false
        case .Ymd_hms_frac_compact_era, .Ymd_hms_frac_compact_prol:
            if len(s) != 17 do return p, false
            y, yk := read4(s, 0); if !yk do return p, false
            mo, mk := read2(s, 4); if !mk do return p, false
            d, dk := read2(s, 6); if !dk do return p, false
            h, hk := read2(s, 8); if !hk do return p, false
            mi, mik := read2(s, 10); if !mik do return p, false
            se, sek := read2(s, 12); if !sek do return p, false
            us, uk := read3millis(s, 14); if !uk do return p, false
            p.year = y; p.month = mo; p.day = d; p.hour = h; p.minute = mi; p.second = se; p.micros = us
            if kind == .Ymd_hms_frac_compact_era && p.year == 0 do return p, false
        }
        // Identical final validation to interpret_program (whole input already consumed by the
        // exact-length check above).
        if p.month < 1 || p.month > 12 do return p, false
        if p.day < 1 || p.day > days_in_month(p.year, p.month) do return p, false
        if p.hour > 23 || p.minute > 59 || p.second > 59 do return p, false
    }
    return p, true
}

// interpret_program runs a precompiled FormatProgram against the input `s`, producing the
// same DateTimeParts (and ok) as interpret_pattern would for the original format string.
interpret_program :: proc(s: []u8, prog: ^FormatProgram) -> (parts: DateTimeParts, ok: bool) {
    // Per-format specialized fast path: when the compiled op list matches a known fixed
    // template, a dedicated inline parser reads the fixed byte layout directly, skipping the
    // op-kind dispatch loop. interpret_fast is a byte-identical specialization (same guards,
    // same calendar validation), so the result equals the generic loop's exactly.
    if prog.fast_kind != .None {
        return interpret_fast(s, prog.fast_kind)
    }

    p := DateTimeParts{ year = 0, month = 1, day = 1, hour = 0, minute = 0, second = 0, micros = 0 }
    si := 0

    for oi := 0; oi < len(prog.ops); oi += 1 {
        op := prog.ops[oi]
        switch op.kind {
        case .Year:
            run := int(op.run)
            if run == 2 {
                v, k := read_digits(s, &si, 2, 2)
                if !k do return p, false
                p.year = 2000 + v
            } else if run == 4 {
                // 4-digit year (yyyy/uuuu) is the dominant case: read four bytes directly with
                // a single unsigned digit-range test each, skipping the read_digits loop and its
                // per-digit overflow guard. 4 digits never overflow i32 (max 9999), matching
                // read_digits(min=max=4) exactly; if fewer than 4 bytes remain or any is a
                // non-digit, reject just as read_digits would.
                #no_bounds_check {
                    if si + 4 > len(s) do return p, false
                    d0 := i32(s[si])     - '0'
                    d1 := i32(s[si + 1]) - '0'
                    d2 := i32(s[si + 2]) - '0'
                    d3 := i32(s[si + 3]) - '0'
                    if u32(d0) > 9 || u32(d1) > 9 || u32(d2) > 9 || u32(d3) > 9 do return p, false
                    p.year = d0 * 1000 + d1 * 100 + d2 * 10 + d3
                    si += 4
                }
            } else {
                v, k := read_digits(s, &si, run, run)
                if !k do return p, false
                p.year = v
            }
            if op.is_year_of_era && p.year == 0 do return p, false
        case .Field:
            v: i32
            if op.run == 2 {
                // Exact 2-digit fields (MM/dd/HH/mm/ss) are the dominant case: read two
                // bytes directly with a single unsigned digit-range test each, skipping the
                // read_digits loop + per-digit overflow guard (a 2-digit i32 cannot overflow).
                if si + 2 > len(s) do return p, false
                d0 := i32(s[si]) - '0'
                d1 := i32(s[si + 1]) - '0'
                if u32(d0) > 9 || u32(d1) > 9 do return p, false
                v = d0 * 10 + d1
                si += 2
            } else {
                vv, k := read_digits(s, &si, int(op.run), 2)
                if !k do return p, false
                v = vv
            }
            switch op.target {
            case .Month:  p.month = v
            case .Day:    p.day = v
            case .Hour:   p.hour = v
            case .Minute: p.minute = v
            case .Second: p.second = v
            }
        case .Fraction:
            run := int(op.run)
            keep := run
            if keep > 6 do keep = 6
            v, k := read_digits(s, &si, keep, keep)
            if !k do return p, false
            if run > keep {
                _, k2 := read_digits(s, &si, run - keep, run - keep)
                if !k2 do return p, false
            }
            scaled := v
            for i := keep; i < 6; i += 1 {
                scaled *= 10
            }
            p.micros = scaled
        case .Offset:
            run := int(op.run)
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
        case .Literal:
            lit := prog.lit_buf[op.lit_off : op.lit_off + op.lit_len]
            for li := 0; li < len(lit); li += 1 {
                if si >= len(s) || s[si] != lit[li] do return p, false
                si += 1
            }
        }
    }

    if si != len(s) do return p, false
    if p.month < 1 || p.month > 12 do return p, false
    if p.day < 1 || p.day > days_in_month(p.year, p.month) do return p, false
    if p.hour > 23 || p.minute > 59 || p.second > 59 do return p, false
    return p, true
}

// parse_date_program / parse_timestamp_program are the compiled-program equivalents of
// parse_date / parse_timestamp, consuming a precompiled FormatProgram (built once at
// schedule-build time) instead of re-walking the raw format bytes per value.
parse_date_program :: proc(s: []u8, prog: ^FormatProgram) -> (days: i32, ok: bool) {
    p, k := interpret_program(s, prog)
    if !k do return 0, false
    return days_from_civil(p.year, p.month, p.day), true
}

parse_timestamp_program :: proc(s: []u8, prog: ^FormatProgram) -> (micros: i64, ok: bool) {
    p, k := interpret_program(s, prog)
    if !k do return 0, false
    wall := micros_from_civil_hms(p.year, p.month, p.day, p.hour, p.minute, p.second, p.micros)
    if p.off_present {
        wall -= i64(p.off_seconds) * 1_000_000
    } else if prog.has_const {
        wall -= i64(prog.const_off_seconds) * 1_000_000
    }
    return wall, true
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
