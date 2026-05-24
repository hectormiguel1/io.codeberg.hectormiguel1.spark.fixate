package fixate

import "core:testing"
import "core:fmt"
import "core:mem"

import bp "./blueprint"
import eng "./engine"
import wr "./writer"
import dt "./datetime"
import sh "./search"
import dec "./decimal"

// ---------------------------------------------------------------------------
// Layout assertions for FieldDefinition (FFI contract with Scala).
// ---------------------------------------------------------------------------
@test
test_field_definition_layout :: proc(t: ^testing.T) {
    testing.expect(t, size_of(bp.FieldDefinition) == 96,
        fmt.tprintf("Expected FieldDefinition size 96, got %d", size_of(bp.FieldDefinition)))
    testing.expect(t, offset_of(bp.FieldDefinition, type_code)      ==  0, "type_code offset")
    testing.expect(t, offset_of(bp.FieldDefinition, precision)       ==  1, "precision offset")
    testing.expect(t, offset_of(bp.FieldDefinition, scale)           ==  2, "scale offset")
    testing.expect(t, offset_of(bp.FieldDefinition, offset)          ==  4, "offset field offset")
    testing.expect(t, offset_of(bp.FieldDefinition, length)          ==  8, "length offset")
    testing.expect(t, offset_of(bp.FieldDefinition, nested_fields)   == 16, "nested_fields offset")
    testing.expect(t, offset_of(bp.FieldDefinition, field_count)     == 24, "field_count offset")
    testing.expect(t, offset_of(bp.FieldDefinition, array_element)   == 32, "array_element offset")
    testing.expect(t, offset_of(bp.FieldDefinition, array_count)     == 40, "array_count offset")
    testing.expect(t, offset_of(bp.FieldDefinition, true_value_ptr)  == 48, "true_value_ptr offset")
    testing.expect(t, offset_of(bp.FieldDefinition, true_value_len)  == 56, "true_value_len offset")
    testing.expect(t, offset_of(bp.FieldDefinition, null_value_ptr)  == 64, "null_value_ptr offset")
    testing.expect(t, offset_of(bp.FieldDefinition, null_value_len)  == 72, "null_value_len offset")
    testing.expect(t, offset_of(bp.FieldDefinition, format_ptr)      == 80, "format_ptr offset")
    testing.expect(t, offset_of(bp.FieldDefinition, format_len)      == 88, "format_len offset")
}

// ---------------------------------------------------------------------------
// parse_date tests
// ---------------------------------------------------------------------------
@test
test_parse_date_iso :: proc(t: ^testing.T) {
    // 1970-01-01 → epoch day 0
    days, ok := dt.parse_date(transmute([]u8)string("1970-01-01"), transmute([]u8)string("yyyy-MM-dd"))
    testing.expect(t, ok, "parse_date 1970-01-01 should succeed")
    testing.expect(t, days == 0, fmt.tprintf("1970-01-01 → expected 0, got %d", days))

    // 1970-01-02 → epoch day 1
    days, ok = dt.parse_date(transmute([]u8)string("1970-01-02"), transmute([]u8)string("yyyy-MM-dd"))
    testing.expect(t, ok, "parse_date 1970-01-02 should succeed")
    testing.expect(t, days == 1, fmt.tprintf("1970-01-02 → expected 1, got %d", days))

    // 2026-05-23:
    // From epoch: 56 years + leap days. Computed: 20597 days.
    // Verify: 2024 is leap, 2000 is leap.
    // y=2026, m=5, d=23:
    //   yy = 2026-1 = 2025 (m<=2 is false, so yy=2026)
    //   era = 2026/400 = 5; yoe = 2026 - 5*400 = 26
    //   doy = (153*(5-3)+2)/5 + 23 - 1 = (153*2+2)/5 + 22 = 308/5 + 22 = 61 + 22 = 83 (0-indexed)
    //   doe = 26*365 + 26/4 - 26/100 + 83 = 9490 + 6 - 0 + 83 = 9579
    //   result = 5*146097 + 9579 - 719468 = 730485 + 9579 - 719468 = 20596
    // Let's trust the algorithm; just check a known reference.
    days, ok = dt.parse_date(transmute([]u8)string("2026-05-23"), transmute([]u8)string("yyyy-MM-dd"))
    testing.expect(t, ok, "parse_date 2026-05-23 should succeed")
    // 2026-05-23: days since epoch. Calculate:
    // From Python: datetime.date(2026,5,23).toordinal() - datetime.date(1970,1,1).toordinal() = 20596
    testing.expect(t, days == 20596, fmt.tprintf("2026-05-23 → expected 20596, got %d", days))

    // 2000-01-01 → known value: 10957 days since epoch
    days, ok = dt.parse_date(transmute([]u8)string("2000-01-01"), transmute([]u8)string("yyyy-MM-dd"))
    testing.expect(t, ok, "parse_date 2000-01-01 should succeed")
    testing.expect(t, days == 10957, fmt.tprintf("2000-01-01 → expected 10957, got %d", days))
}

@test
test_parse_date_compact :: proc(t: ^testing.T) {
    days, ok := dt.parse_date(transmute([]u8)string("19700101"), transmute([]u8)string("yyyyMMdd"))
    testing.expect(t, ok, "parse_date yyyyMMdd 1970-01-01 should succeed")
    testing.expect(t, days == 0, fmt.tprintf("19700101 → expected 0, got %d", days))

    days, ok = dt.parse_date(transmute([]u8)string("20260523"), transmute([]u8)string("yyyyMMdd"))
    testing.expect(t, ok, "parse_date yyyyMMdd 2026-05-23 should succeed")
    testing.expect(t, days == 20596, fmt.tprintf("20260523 → expected 20596, got %d", days))
}

@test
test_parse_date_us_slash :: proc(t: ^testing.T) {
    days, ok := dt.parse_date(transmute([]u8)string("01/01/1970"), transmute([]u8)string("MM/dd/yyyy"))
    testing.expect(t, ok, "parse_date MM/dd/yyyy 1970-01-01 should succeed")
    testing.expect(t, days == 0, fmt.tprintf("01/01/1970 → expected 0, got %d", days))

    days, ok = dt.parse_date(transmute([]u8)string("05/23/2026"), transmute([]u8)string("MM/dd/yyyy"))
    testing.expect(t, ok, "parse_date MM/dd/yyyy 2026-05-23 should succeed")
    testing.expect(t, days == 20596, fmt.tprintf("05/23/2026 → expected 20596, got %d", days))
}

@test
test_parse_date_malformed :: proc(t: ^testing.T) {
    // Wrong separator
    _, ok := dt.parse_date(transmute([]u8)string("2026/05/23"), transmute([]u8)string("yyyy-MM-dd"))
    testing.expect(t, !ok, "parse_date with wrong separator should fail")

    // Too short
    _, ok = dt.parse_date(transmute([]u8)string("2026-05"), transmute([]u8)string("yyyy-MM-dd"))
    testing.expect(t, !ok, "parse_date too short should fail")

    // Letters in numeric fields
    _, ok = dt.parse_date(transmute([]u8)string("20ab-05-23"), transmute([]u8)string("yyyy-MM-dd"))
    testing.expect(t, !ok, "parse_date with letters should fail")

    // Pattern/input shape mismatch: "dd-MM-yyyy" against an ISO-looking input
    // fails on the literal '-' that lands on a digit (input/literal mismatch).
    _, ok = dt.parse_date(transmute([]u8)string("2026-05-23"), transmute([]u8)string("dd-MM-yyyy"))
    testing.expect(t, !ok, "parse_date with mismatched pattern shape should fail")

    // Trailing/unconsumed input must be rejected.
    _, ok = dt.parse_date(transmute([]u8)string("2026-05-23X"), transmute([]u8)string("yyyy-MM-dd"))
    testing.expect(t, !ok, "parse_date with leftover input should fail")
}

// ---------------------------------------------------------------------------
// General pattern support (ENH-001)
// ---------------------------------------------------------------------------
@test
test_parse_date_general_formats :: proc(t: ^testing.T) {
    // yyyyMMdd
    days, ok := dt.parse_date(transmute([]u8)string("20240229"), transmute([]u8)string("yyyyMMdd"))
    testing.expect(t, ok, "yyyyMMdd 2024-02-29 should succeed")
    testing.expect(t, days == 19782, fmt.tprintf("2024-02-29 → expected 19782, got %d", days))

    // yyyyMM — day defaults to 1
    days, ok = dt.parse_date(transmute([]u8)string("202405"), transmute([]u8)string("yyyyMM"))
    testing.expect(t, ok, "yyyyMM should succeed with default day 1")
    days2, _ := dt.parse_date(transmute([]u8)string("2024-05-01"), transmute([]u8)string("yyyy-MM-dd"))
    testing.expect(t, days == days2, fmt.tprintf("yyyyMM 202405 should equal 2024-05-01, got %d vs %d", days, days2))

    // uuuuMMdd — u treated as y
    days, ok = dt.parse_date(transmute([]u8)string("20260523"), transmute([]u8)string("uuuuMMdd"))
    testing.expect(t, ok, "uuuuMMdd should succeed")
    testing.expect(t, days == 20596, fmt.tprintf("uuuuMMdd 20260523 → expected 20596, got %d", days))

    // uuuuMM — day defaults to 1
    days, ok = dt.parse_date(transmute([]u8)string("202405"), transmute([]u8)string("uuuuMM"))
    testing.expect(t, ok, "uuuuMM should succeed with default day 1")
    testing.expect(t, days == days2, fmt.tprintf("uuuuMM 202405 should equal 2024-05-01, got %d", days))

    // yyyy/MM/dd
    days, ok = dt.parse_date(transmute([]u8)string("2026/05/23"), transmute([]u8)string("yyyy/MM/dd"))
    testing.expect(t, ok, "yyyy/MM/dd should succeed")
    testing.expect(t, days == 20596, fmt.tprintf("yyyy/MM/dd → expected 20596, got %d", days))

    // dd-MM-yyyy
    days, ok = dt.parse_date(transmute([]u8)string("23-05-2026"), transmute([]u8)string("dd-MM-yyyy"))
    testing.expect(t, ok, "dd-MM-yyyy should succeed")
    testing.expect(t, days == 20596, fmt.tprintf("dd-MM-yyyy → expected 20596, got %d", days))

    // d/M/yyyy — single-digit month/day
    days, ok = dt.parse_date(transmute([]u8)string("3/5/2026"), transmute([]u8)string("d/M/yyyy"))
    testing.expect(t, ok, "d/M/yyyy single-digit should succeed")
    days3, _ := dt.parse_date(transmute([]u8)string("2026-05-03"), transmute([]u8)string("yyyy-MM-dd"))
    testing.expect(t, days == days3, fmt.tprintf("d/M/yyyy 3/5/2026 should equal 2026-05-03, got %d vs %d", days, days3))

    // yy-MM-dd — 2-digit year maps to 20yy
    days, ok = dt.parse_date(transmute([]u8)string("26-05-23"), transmute([]u8)string("yy-MM-dd"))
    testing.expect(t, ok, "yy-MM-dd should succeed")
    testing.expect(t, days == 20596, fmt.tprintf("yy-MM-dd 26-05-23 → expected 20596, got %d", days))
}

// ---------------------------------------------------------------------------
// Calendar validation (FIX-001 / FIX-009)
// ---------------------------------------------------------------------------
@test
test_parse_date_validation :: proc(t: ^testing.T) {
    // Accept a real leap day.
    days, ok := dt.parse_date(transmute([]u8)string("2024-02-29"), transmute([]u8)string("yyyy-MM-dd"))
    testing.expect(t, ok, "2024-02-29 (leap) should succeed")
    testing.expect(t, days == 19782, fmt.tprintf("2024-02-29 → expected 19782, got %d", days))

    // Reject Feb 29 in a non-leap year.
    _, ok = dt.parse_date(transmute([]u8)string("2023-02-29"), transmute([]u8)string("yyyy-MM-dd"))
    testing.expect(t, !ok, "2023-02-29 (non-leap) should be rejected")

    // Reject Feb 30.
    _, ok = dt.parse_date(transmute([]u8)string("2021-02-30"), transmute([]u8)string("yyyy-MM-dd"))
    testing.expect(t, !ok, "2021-02-30 should be rejected")

    // Reject April 31 (30-day month).
    _, ok = dt.parse_date(transmute([]u8)string("2021-04-31"), transmute([]u8)string("yyyy-MM-dd"))
    testing.expect(t, !ok, "2021-04-31 should be rejected")

    // Reject month 13.
    _, ok = dt.parse_date(transmute([]u8)string("2021-13-01"), transmute([]u8)string("yyyy-MM-dd"))
    testing.expect(t, !ok, "2021-13-01 should be rejected")

    // Reject month 00.
    _, ok = dt.parse_date(transmute([]u8)string("2021-00-10"), transmute([]u8)string("yyyy-MM-dd"))
    testing.expect(t, !ok, "2021-00-10 should be rejected")

    // Reject day 00.
    _, ok = dt.parse_date(transmute([]u8)string("2021-05-00"), transmute([]u8)string("yyyy-MM-dd"))
    testing.expect(t, !ok, "2021-05-00 should be rejected")

    // 1900 is NOT a leap year (century not divisible by 400).
    _, ok = dt.parse_date(transmute([]u8)string("1900-02-29"), transmute([]u8)string("yyyy-MM-dd"))
    testing.expect(t, !ok, "1900-02-29 should be rejected (1900 is not a leap year)")

    // 2000 IS a leap year (divisible by 400).
    _, ok = dt.parse_date(transmute([]u8)string("2000-02-29"), transmute([]u8)string("yyyy-MM-dd"))
    testing.expect(t, ok, "2000-02-29 should be accepted (2000 is a leap year)")
}

// ---------------------------------------------------------------------------
// parse_timestamp tests
// ---------------------------------------------------------------------------
@test
test_parse_timestamp_space :: proc(t: ^testing.T) {
    // 1970-01-01 00:00:00 → 0 micros
    micros, ok := dt.parse_timestamp(
        transmute([]u8)string("1970-01-01 00:00:00"),
        transmute([]u8)string("yyyy-MM-dd HH:mm:ss"),
    )
    testing.expect(t, ok, "parse_timestamp 1970-01-01 00:00:00 should succeed")
    testing.expect(t, micros == 0, fmt.tprintf("epoch → expected 0, got %d", micros))

    // 1970-01-01 00:00:01 → 1_000_000 micros
    micros, ok = dt.parse_timestamp(
        transmute([]u8)string("1970-01-01 00:00:01"),
        transmute([]u8)string("yyyy-MM-dd HH:mm:ss"),
    )
    testing.expect(t, ok, "parse_timestamp +1s should succeed")
    testing.expect(t, micros == 1_000_000, fmt.tprintf("+1s → expected 1000000, got %d", micros))

    // 2026-05-23 14:30:00 → days_micros + time_micros
    // days=20596, offset=20596*86400*1e6 + 14*3600*1e6 + 30*60*1e6
    //           = 1779494400000000 + 50400000000 + 1800000000
    //           = 1779546600000000
    micros, ok = dt.parse_timestamp(
        transmute([]u8)string("2026-05-23 14:30:00"),
        transmute([]u8)string("yyyy-MM-dd HH:mm:ss"),
    )
    testing.expect(t, ok, "parse_timestamp 2026-05-23 14:30:00 should succeed")
    testing.expect(t, micros == 1779546600000000,
        fmt.tprintf("2026-05-23 14:30:00 → expected 1779546600000000, got %d", micros))
}

@test
test_parse_timestamp_millis :: proc(t: ^testing.T) {
    // 1970-01-01 00:00:00.123 → 123_000 micros
    micros, ok := dt.parse_timestamp(
        transmute([]u8)string("1970-01-01 00:00:00.123"),
        transmute([]u8)string("yyyy-MM-dd HH:mm:ss.SSS"),
    )
    testing.expect(t, ok, "parse_timestamp .SSS 1970-01-01 00:00:00.123 should succeed")
    testing.expect(t, micros == 123_000, fmt.tprintf("0.123s → expected 123000, got %d", micros))
}

// L7: a fractional-seconds run of ≥10 `S` would overflow the i32 accumulator
// before scaling. With the cap, only the first 6 digits contribute (micros) and
// the remaining digits are consumed but ignored — no overflow, no wrap.
@test
test_parse_timestamp_long_fraction :: proc(t: ^testing.T) {
    // 12 fractional digits: "123456789012". Pre-cap this overflows i32
    // (123456789012 > 2^31). Post-cap: keep "123456" → 123456 micros.
    micros, ok := dt.parse_timestamp(
        transmute([]u8)string("1970-01-01 00:00:00.123456789012"),
        transmute([]u8)string("yyyy-MM-dd HH:mm:ss.SSSSSSSSSSSS"),  // 12 S's
    )
    testing.expect(t, ok, "parse_timestamp 12-digit fraction should succeed")
    testing.expect(t, micros == 123_456,
        fmt.tprintf("12-digit fraction → expected 123456 micros (first 6 digits), got %d", micros))

    // 9 fractional digits (nanos): "123456789" → 123456 micros (first 6).
    micros, ok = dt.parse_timestamp(
        transmute([]u8)string("1970-01-01 00:00:00.123456789"),
        transmute([]u8)string("yyyy-MM-dd HH:mm:ss.SSSSSSSSS"),  // 9 S's
    )
    testing.expect(t, ok, "parse_timestamp 9-digit fraction should succeed")
    testing.expect(t, micros == 123_456,
        fmt.tprintf("9-digit fraction → expected 123456 micros, got %d", micros))

    // The full run of digits must still be present: 12 S's but only 6 digits → fail.
    _, ok = dt.parse_timestamp(
        transmute([]u8)string("1970-01-01 00:00:00.123456"),
        transmute([]u8)string("yyyy-MM-dd HH:mm:ss.SSSSSSSSSSSS"),  // 12 S's
    )
    testing.expect(t, !ok, "12 S's with only 6 supplied digits should fail (input not fully matched)")
}

@test
test_parse_timestamp_iso_t :: proc(t: ^testing.T) {
    // 1970-01-01T00:00:00 → 0 micros
    micros, ok := dt.parse_timestamp(
        transmute([]u8)string("1970-01-01T00:00:00"),
        transmute([]u8)string("yyyy-MM-dd'T'HH:mm:ss"),
    )
    testing.expect(t, ok, "parse_timestamp T-sep 1970-01-01T00:00:00 should succeed")
    testing.expect(t, micros == 0, fmt.tprintf("epoch T-sep → expected 0, got %d", micros))

    // 2026-05-23T14:30:00 — same value as space-sep test
    micros, ok = dt.parse_timestamp(
        transmute([]u8)string("2026-05-23T14:30:00"),
        transmute([]u8)string("yyyy-MM-dd'T'HH:mm:ss"),
    )
    testing.expect(t, ok, "parse_timestamp T-sep 2026-05-23T14:30:00 should succeed")
    testing.expect(t, micros == 1779546600000000,
        fmt.tprintf("2026-05-23T14:30:00 → expected 1779546600000000, got %d", micros))
}

@test
test_parse_timestamp_malformed :: proc(t: ^testing.T) {
    // Wrong separator (space vs T)
    _, ok := dt.parse_timestamp(
        transmute([]u8)string("2026-05-23X14:30:00"),
        transmute([]u8)string("yyyy-MM-dd'T'HH:mm:ss"),
    )
    testing.expect(t, !ok, "Wrong separator should fail")

    // Wrong length
    _, ok = dt.parse_timestamp(
        transmute([]u8)string("2026-05-23 14:30"),
        transmute([]u8)string("yyyy-MM-dd HH:mm:ss"),
    )
    testing.expect(t, !ok, "Too short timestamp should fail")

    // Pattern/input shape mismatch: literal '/' lands on a '-' in the input.
    _, ok = dt.parse_timestamp(
        transmute([]u8)string("2026-05-23 14:30:00"),
        transmute([]u8)string("yyyy/MM/dd HH:mm:ss"),
    )
    testing.expect(t, !ok, "Mismatched pattern shape should fail")
}

// ---------------------------------------------------------------------------
// General timestamp patterns + clock validation (ENH-001 / FIX-009)
// ---------------------------------------------------------------------------
@test
test_parse_timestamp_general :: proc(t: ^testing.T) {
    // Compact form yyyyMMddHHmmss.
    micros, ok := dt.parse_timestamp(
        transmute([]u8)string("19700101000001"),
        transmute([]u8)string("yyyyMMddHHmmss"),
    )
    testing.expect(t, ok, "yyyyMMddHHmmss epoch+1s should succeed")
    testing.expect(t, micros == 1_000_000, fmt.tprintf("compact +1s → expected 1000000, got %d", micros))

    // Same compact form at a known instant.
    micros, ok = dt.parse_timestamp(
        transmute([]u8)string("20260523143000"),
        transmute([]u8)string("yyyyMMddHHmmss"),
    )
    testing.expect(t, ok, "yyyyMMddHHmmss 2026-05-23 14:30:00 should succeed")
    testing.expect(t, micros == 1779546600000000,
        fmt.tprintf("compact 20260523143000 → expected 1779546600000000, got %d", micros))

    // Fractional SSS milliseconds → microseconds (×1000).
    micros, ok = dt.parse_timestamp(
        transmute([]u8)string("1970-01-01 00:00:00.123"),
        transmute([]u8)string("yyyy-MM-dd HH:mm:ss.SSS"),
    )
    testing.expect(t, ok, ".SSS should succeed")
    testing.expect(t, micros == 123_000, fmt.tprintf(".123 → expected 123000, got %d", micros))

    // Six-digit fraction SSSSSS is already microseconds (no scaling).
    micros, ok = dt.parse_timestamp(
        transmute([]u8)string("1970-01-01 00:00:00.123456"),
        transmute([]u8)string("yyyy-MM-dd HH:mm:ss.SSSSSS"),
    )
    testing.expect(t, ok, ".SSSSSS should succeed")
    testing.expect(t, micros == 123_456, fmt.tprintf(".123456 → expected 123456, got %d", micros))
}

@test
test_parse_timestamp_clock_validation :: proc(t: ^testing.T) {
    // Reject seconds == 60 (FIX-009: previously wrongly accepted).
    _, ok := dt.parse_timestamp(
        transmute([]u8)string("1970-01-01 00:00:60"),
        transmute([]u8)string("yyyy-MM-dd HH:mm:ss"),
    )
    testing.expect(t, !ok, "seconds == 60 should be rejected")

    // Reject minute == 60.
    _, ok = dt.parse_timestamp(
        transmute([]u8)string("1970-01-01 00:60:00"),
        transmute([]u8)string("yyyy-MM-dd HH:mm:ss"),
    )
    testing.expect(t, !ok, "minute == 60 should be rejected")

    // Reject hour == 24.
    _, ok = dt.parse_timestamp(
        transmute([]u8)string("1970-01-01 24:00:00"),
        transmute([]u8)string("yyyy-MM-dd HH:mm:ss"),
    )
    testing.expect(t, !ok, "hour == 24 should be rejected")

    // Reject an invalid calendar date in a timestamp too (FIX-001).
    _, ok = dt.parse_timestamp(
        transmute([]u8)string("2023-02-29 00:00:00"),
        transmute([]u8)string("yyyy-MM-dd HH:mm:ss"),
    )
    testing.expect(t, !ok, "2023-02-29 (non-leap) timestamp should be rejected")
}

// ---------------------------------------------------------------------------
// Per-column timezone support (offset tokens + constant TZ suffix)
// ---------------------------------------------------------------------------
@test
test_parse_timestamp_offset_xxx :: proc(t: ^testing.T) {
    // 2024-01-01T12:00:00+05:00 → instant is 07:00:00Z.
    micros, ok := dt.parse_timestamp(
        transmute([]u8)string("2024-01-01T12:00:00+05:00"),
        transmute([]u8)string("yyyy-MM-dd'T'HH:mm:ssXXX"),
    )
    testing.expect(t, ok, "XXX +05:00 should succeed")
    expected, _ := dt.parse_timestamp(
        transmute([]u8)string("2024-01-01T07:00:00"),
        transmute([]u8)string("yyyy-MM-dd'T'HH:mm:ss"),
    )
    testing.expect(t, micros == expected,
        fmt.tprintf("+05:00 → expected %d (07:00Z), got %d", expected, micros))

    // Same wall-clock with Z → no shift, 12:00:00Z.
    micros, ok = dt.parse_timestamp(
        transmute([]u8)string("2024-01-01T12:00:00Z"),
        transmute([]u8)string("yyyy-MM-dd'T'HH:mm:ssXXX"),
    )
    testing.expect(t, ok, "XXX Z should succeed")
    expectedZ, _ := dt.parse_timestamp(
        transmute([]u8)string("2024-01-01T12:00:00"),
        transmute([]u8)string("yyyy-MM-dd'T'HH:mm:ss"),
    )
    testing.expect(t, micros == expectedZ,
        fmt.tprintf("Z → expected %d (12:00Z), got %d", expectedZ, micros))

    // Negative offset -06:00 → instant is 18:00:00Z.
    micros, ok = dt.parse_timestamp(
        transmute([]u8)string("2024-01-01T12:00:00-06:00"),
        transmute([]u8)string("yyyy-MM-dd'T'HH:mm:ssXXX"),
    )
    testing.expect(t, ok, "XXX -06:00 should succeed")
    expectedNeg, _ := dt.parse_timestamp(
        transmute([]u8)string("2024-01-01T18:00:00"),
        transmute([]u8)string("yyyy-MM-dd'T'HH:mm:ss"),
    )
    testing.expect(t, micros == expectedNeg,
        fmt.tprintf("-06:00 → expected %d (18:00Z), got %d", expectedNeg, micros))
}

@test
test_parse_timestamp_offset_xx :: proc(t: ^testing.T) {
    // XX → sign+HHMM (no colon). +0530 → instant 06:30:00Z.
    micros, ok := dt.parse_timestamp(
        transmute([]u8)string("2024-01-01T12:00:00+0530"),
        transmute([]u8)string("yyyy-MM-dd'T'HH:mm:ssXX"),
    )
    testing.expect(t, ok, "XX +0530 should succeed")
    expected, _ := dt.parse_timestamp(
        transmute([]u8)string("2024-01-01T06:30:00"),
        transmute([]u8)string("yyyy-MM-dd'T'HH:mm:ss"),
    )
    testing.expect(t, micros == expected,
        fmt.tprintf("+0530 → expected %d (06:30Z), got %d", expected, micros))
}

@test
test_parse_timestamp_offset_x :: proc(t: ^testing.T) {
    // X → sign+HH. +05 → instant 07:00:00Z.
    micros, ok := dt.parse_timestamp(
        transmute([]u8)string("2024-01-01T12:00:00+05"),
        transmute([]u8)string("yyyy-MM-dd'T'HH:mm:ssX"),
    )
    testing.expect(t, ok, "X +05 should succeed")
    expected, _ := dt.parse_timestamp(
        transmute([]u8)string("2024-01-01T07:00:00"),
        transmute([]u8)string("yyyy-MM-dd'T'HH:mm:ss"),
    )
    testing.expect(t, micros == expected,
        fmt.tprintf("+05 → expected %d (07:00Z), got %d", expected, micros))

    // X with Z → no shift.
    micros, ok = dt.parse_timestamp(
        transmute([]u8)string("2024-01-01T12:00:00Z"),
        transmute([]u8)string("yyyy-MM-dd'T'HH:mm:ssX"),
    )
    testing.expect(t, ok, "X Z should succeed")
    expectedZ, _ := dt.parse_timestamp(
        transmute([]u8)string("2024-01-01T12:00:00"),
        transmute([]u8)string("yyyy-MM-dd'T'HH:mm:ss"),
    )
    testing.expect(t, micros == expectedZ,
        fmt.tprintf("X Z → expected %d, got %d", expectedZ, micros))
}

@test
test_parse_timestamp_const_tz_suffix :: proc(t: ^testing.T) {
    // "yyyy-MM-dd HH:mm:ss\x00TZ-21600" with "2024-01-01 06:00:00":
    // const offset = -21600s (−06:00). instant = wall − (−21600) = wall + 6h = 12:00:00Z.
    format := transmute([]u8)string("yyyy-MM-dd HH:mm:ss\x00TZ-21600")
    micros, ok := dt.parse_timestamp(transmute([]u8)string("2024-01-01 06:00:00"), format)
    testing.expect(t, ok, "const TZ suffix should succeed")
    expected, _ := dt.parse_timestamp(
        transmute([]u8)string("2024-01-01 12:00:00"),
        transmute([]u8)string("yyyy-MM-dd HH:mm:ss"),
    )
    testing.expect(t, micros == expected,
        fmt.tprintf("TZ-21600 → expected %d (12:00Z), got %d", expected, micros))

    // Positive const offset +05:30 = 19800s with "2024-01-01 12:00:00":
    // instant = wall − 19800s = 06:30:00Z.
    format2 := transmute([]u8)string("yyyy-MM-dd HH:mm:ss\x00TZ19800")
    micros, ok = dt.parse_timestamp(transmute([]u8)string("2024-01-01 12:00:00"), format2)
    testing.expect(t, ok, "const TZ +19800 should succeed")
    expected2, _ := dt.parse_timestamp(
        transmute([]u8)string("2024-01-01 06:30:00"),
        transmute([]u8)string("yyyy-MM-dd HH:mm:ss"),
    )
    testing.expect(t, micros == expected2,
        fmt.tprintf("TZ19800 → expected %d (06:30Z), got %d", expected2, micros))
}

@test
test_parse_timestamp_default_utc_unchanged :: proc(t: ^testing.T) {
    // No offset token and no TZ suffix → wall-clock treated as UTC (unchanged).
    micros, ok := dt.parse_timestamp(
        transmute([]u8)string("2024-01-01 12:00:00"),
        transmute([]u8)string("yyyy-MM-dd HH:mm:ss"),
    )
    testing.expect(t, ok, "default UTC should succeed")
    // 2024-01-01 = epoch day 19723; 12:00:00 = 43200s.
    days := dt.parse_date(transmute([]u8)string("2024-01-01"), transmute([]u8)string("yyyy-MM-dd")) or_else 0
    expected := i64(days) * 86400_000_000 + 43200_000_000
    testing.expect(t, micros == expected,
        fmt.tprintf("default UTC → expected %d, got %d", expected, micros))
}

@test
test_parse_date_ignores_tz_suffix :: proc(t: ^testing.T) {
    // parse_date must strip a stray \x00TZ suffix gracefully and stay tz-independent.
    days, ok := dt.parse_date(
        transmute([]u8)string("2024-01-01"),
        transmute([]u8)string("yyyy-MM-dd\x00TZ-21600"),
    )
    testing.expect(t, ok, "parse_date with TZ suffix should succeed")
    expected, _ := dt.parse_date(transmute([]u8)string("2024-01-01"), transmute([]u8)string("yyyy-MM-dd"))
    testing.expect(t, days == expected,
        fmt.tprintf("parse_date TZ suffix → expected %d, got %d", expected, days))
}

// ---------------------------------------------------------------------------
// Per-column null sentinel tests via parse_field_flat
// ---------------------------------------------------------------------------

// make_test_engine builds a minimal engine for flat-parse tests.
// arena_buf must remain alive for the duration of the test.
// Mirrors the fixate_initialize pattern: copies the arena into the engine
// and re-derives the allocator from the engine-owned copy.
make_test_engine :: proc(arena_buf: []u8, blank_as_null: bool) -> ^eng.EngineInstance {
    temp_arena: mem.Arena
    mem.arena_init(&temp_arena, arena_buf)
    allocator := mem.arena_allocator(&temp_arena)
    engine_inst, _ := new(eng.EngineInstance, allocator)
    // Copy arena into the engine-owned field and re-derive allocator from that copy.
    engine_inst.arena = temp_arena
    engine_inst.allocator = mem.arena_allocator(&engine_inst.arena)
    engine_inst.config.blank_as_null = blank_as_null
    engine_inst.config.null_guard_len = 0
    engine_inst.config.null_guard = nil
    engine_inst.config.zero_numerics_as_null = false
    engine_inst.config.decimal_rounding_mode = .HalfUp
    // Set precomputed values that row_writer_init checks.
    engine_inst.null_bitset_size = 8     // (1 field + 63)/64 * 8
    engine_inst.initial_var_offset = 16  // 8 (null bitset) + 1 field * 8
    engine_inst.fixed_bounds_safe = false
    // parse_field_flat now invokes parse kernels through engine.dispatch.
    engine_inst.dispatch = eng.Dispatch{
        char_search   = sh.char_search_select(),
        parse_long    = wr.parse_long_fast,
        parse_f64     = wr.parse_f64_fast,
        parse_decimal = dec.parse_decimal_fast,
    }
    return engine_inst
}

// init_row_writer_for_test initializes a row writer for 1 field without needing
// a blueprint pointer in the engine (avoids nil-deref in row_writer_init).
init_row_writer_for_test :: proc(writer: ^wr.UnsafeRowWriter, buf: []u8) {
    wr.row_writer_init(writer, buf, 1, nil)
    // row_writer_init with nil engine computes null_bitset_size and initial_var_offset
    // from field_count, so no extra setup needed.
}

@test
test_null_sentinel_per_column :: proc(t: ^testing.T) {
    arena_buf := make([]u8, 64*1024)
    defer delete(arena_buf)
    engine_inst := make_test_engine(arena_buf, false)

    // null sentinel = "NULL"
    null_sentinel := []u8{'N', 'U', 'L', 'L'}

    // Build ParseInstruction for a String field at offset 0, length 10.
    inst := bp.ParseInstruction{
        type_code       = .String,
        src_offset      = 0,
        src_length      = 10,
        dst_field       = 0,
        null_value_ptr  = raw_data(null_sentinel),
        null_value_len  = 4,
    }
    insts := []bp.ParseInstruction{inst}

    // Record containing "NULL      " (padded to 10 bytes).
    record := []u8{'N', 'U', 'L', 'L', ' ', ' ', ' ', ' ', ' ', ' '}

    row_buf := make([]u8, 256)
    defer delete(row_buf)

    writer_inst: wr.UnsafeRowWriter
    init_row_writer_for_test(&writer_inst, row_buf)

    ok := wr.parse_field_flat(engine_inst, record, &insts[0], &writer_inst, insts)
    testing.expect(t, ok, "parse_field_flat should return ok=true for null sentinel")

    // Bit 0 of the null bitset (at byte 0) should be set.
    null_word := (transmute(^u64)&row_buf[0])^
    testing.expect(t, (null_word & 1) == 1,
        "Field 0 should be null when value matches null_value sentinel")
}

@test
test_null_sentinel_non_matching :: proc(t: ^testing.T) {
    arena_buf := make([]u8, 64*1024)
    defer delete(arena_buf)
    engine_inst := make_test_engine(arena_buf, false)

    null_sentinel := []u8{'N', 'U', 'L', 'L'}

    inst := bp.ParseInstruction{
        type_code       = .Int,
        src_offset      = 0,
        src_length      = 5,
        dst_field       = 0,
        null_value_ptr  = raw_data(null_sentinel),
        null_value_len  = 4,
    }
    insts := []bp.ParseInstruction{inst}

    // Record containing "  42 " (not "NULL"), should parse as integer 42.
    record := []u8{' ', ' ', '4', '2', ' '}

    row_buf := make([]u8, 256)
    defer delete(row_buf)

    writer_inst: wr.UnsafeRowWriter
    init_row_writer_for_test(&writer_inst, row_buf)

    ok := wr.parse_field_flat(engine_inst, record, &insts[0], &writer_inst, insts)
    testing.expect(t, ok, "parse_field_flat should succeed for non-null value")

    // Null bit should be clear.
    null_word := (transmute(^u64)&row_buf[0])^
    testing.expect(t, (null_word & 1) == 0, "Field 0 should NOT be null when value differs from sentinel")

    // Value should be 42.
    val := (transmute(^i64)&row_buf[8])^
    testing.expect(t, val == 42, fmt.tprintf("Expected 42, got %d", val))
}

// ---------------------------------------------------------------------------
// Date field parsing via parse_field_flat
// ---------------------------------------------------------------------------
@test
test_parse_field_flat_date_format :: proc(t: ^testing.T) {
    arena_buf := make([]u8, 64*1024)
    defer delete(arena_buf)
    engine_inst := make_test_engine(arena_buf, false)

    format_str := []u8{'y', 'y', 'y', 'y', '-', 'M', 'M', '-', 'd', 'd'}  // "yyyy-MM-dd"

    inst := bp.ParseInstruction{
        type_code   = .Date,
        src_offset  = 0,
        src_length  = 10,
        dst_field   = 0,
        format_ptr  = raw_data(format_str),
        format_len  = u32(len(format_str)),
    }
    insts := []bp.ParseInstruction{inst}

    // "1970-01-01" → epoch day 0
    record := transmute([]u8)string("1970-01-01")

    row_buf := make([]u8, 256)
    defer delete(row_buf)

    writer_inst: wr.UnsafeRowWriter
    init_row_writer_for_test(&writer_inst, row_buf)

    ok := wr.parse_field_flat(engine_inst, record, &insts[0], &writer_inst, insts)
    testing.expect(t, ok, "parse_field_flat Date should succeed")

    null_word := (transmute(^u64)&row_buf[0])^
    testing.expect(t, (null_word & 1) == 0, "Date field should not be null")

    val := (transmute(^i64)&row_buf[8])^
    testing.expect(t, val == 0, fmt.tprintf("1970-01-01 → expected 0 epoch days, got %d", val))
}

@test
test_parse_field_flat_date_format_known :: proc(t: ^testing.T) {
    arena_buf := make([]u8, 64*1024)
    defer delete(arena_buf)
    engine_inst := make_test_engine(arena_buf, false)

    format_str := []u8{'y', 'y', 'y', 'y', '-', 'M', 'M', '-', 'd', 'd'}

    inst := bp.ParseInstruction{
        type_code   = .Date,
        src_offset  = 0,
        src_length  = 10,
        dst_field   = 0,
        format_ptr  = raw_data(format_str),
        format_len  = u32(len(format_str)),
    }
    insts := []bp.ParseInstruction{inst}

    record := transmute([]u8)string("2026-05-23")

    row_buf := make([]u8, 256)
    defer delete(row_buf)

    writer_inst: wr.UnsafeRowWriter
    init_row_writer_for_test(&writer_inst, row_buf)

    ok := wr.parse_field_flat(engine_inst, record, &insts[0], &writer_inst, insts)
    testing.expect(t, ok, "parse_field_flat Date 2026-05-23 should succeed")

    val := (transmute(^i64)&row_buf[8])^
    testing.expect(t, val == 20596,
        fmt.tprintf("2026-05-23 → expected 20596 epoch days, got %d", val))
}

// ---------------------------------------------------------------------------
// Timestamp field parsing via parse_field_flat
// ---------------------------------------------------------------------------
@test
test_parse_field_flat_timestamp_format :: proc(t: ^testing.T) {
    arena_buf := make([]u8, 64*1024)
    defer delete(arena_buf)
    engine_inst := make_test_engine(arena_buf, false)

    format_str := transmute([]u8)string("yyyy-MM-dd HH:mm:ss")

    inst := bp.ParseInstruction{
        type_code   = .Timestamp,
        src_offset  = 0,
        src_length  = 19,
        dst_field   = 0,
        format_ptr  = raw_data(format_str),
        format_len  = u32(len(format_str)),
    }
    insts := []bp.ParseInstruction{inst}

    record := transmute([]u8)string("1970-01-01 00:00:01")

    row_buf := make([]u8, 256)
    defer delete(row_buf)

    writer_inst: wr.UnsafeRowWriter
    init_row_writer_for_test(&writer_inst, row_buf)

    ok := wr.parse_field_flat(engine_inst, record, &insts[0], &writer_inst, insts)
    testing.expect(t, ok, "parse_field_flat Timestamp should succeed")

    null_word := (transmute(^u64)&row_buf[0])^
    testing.expect(t, (null_word & 1) == 0, "Timestamp field should not be null")

    val := (transmute(^i64)&row_buf[8])^
    testing.expect(t, val == 1_000_000,
        fmt.tprintf("1970-01-01 00:00:01 → expected 1000000 micros, got %d", val))
}
