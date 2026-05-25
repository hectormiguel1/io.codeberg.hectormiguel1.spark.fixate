package io.codeberg.hectormiguel.spark.fixate

import org.apache.spark.SparkException
import org.apache.spark.sql.types._

/**
 * ENH-001: end-to-end reads of DateType/TimestampType columns using the NEW general
 * datetime formats added natively (yyyyMMdd, yyyyMM, uuuuMMdd, uuuuMM, dd-MM-yyyy, and a
 * compact timestamp yyyyMMddHHmmss), plus invalid-date handling per parse mode.
 *
 * NOTE: these depend on the native datetime general-format feature another agent is adding;
 * they will be exercised centrally after the native rebuild.
 */
class DateTimeFormatSpec extends FixateTestBase {

  private def readDate(path: String, len: Int, fmt: String, mode: String = "FAILFAST") =
    spark.read.format(FORMAT).option("compression", "gzip").option("mode", mode)
      .schema(new StructType().add("dt", DateType, true,
        new MetadataBuilder().putLong("length", len.toLong).putString("format", fmt).build()))
      .load(path)

  test("ENH-001: DateType with yyyyMMdd parses to the expected Spark date") {
    val path = writeGzipFile("fmt_yyyyMMdd.gz", "20240101\n20251231\n")
    val rows = readDate(path, 8, "yyyyMMdd").collect()
    rows.map(_.getDate(0)).toSeq shouldBe Seq(
      java.sql.Date.valueOf("2024-01-01"), java.sql.Date.valueOf("2025-12-31"))
  }

  test("ENH-001: DateType with uuuuMMdd parses to the expected Spark date") {
    val path = writeGzipFile("fmt_uuuuMMdd.gz", "20240101\n20251231\n")
    val rows = readDate(path, 8, "uuuuMMdd").collect()
    rows.map(_.getDate(0)).toSeq shouldBe Seq(
      java.sql.Date.valueOf("2024-01-01"), java.sql.Date.valueOf("2025-12-31"))
  }

  test("ENH-001: DateType with yyyyMM parses to the first day of the month") {
    val path = writeGzipFile("fmt_yyyyMM.gz", "202401\n202512\n")
    val rows = readDate(path, 6, "yyyyMM").collect()
    rows.map(_.getDate(0)).toSeq shouldBe Seq(
      java.sql.Date.valueOf("2024-01-01"), java.sql.Date.valueOf("2025-12-01"))
  }

  test("ENH-001: DateType with uuuuMM parses to the first day of the month") {
    val path = writeGzipFile("fmt_uuuuMM.gz", "202401\n202512\n")
    val rows = readDate(path, 6, "uuuuMM").collect()
    rows.map(_.getDate(0)).toSeq shouldBe Seq(
      java.sql.Date.valueOf("2024-01-01"), java.sql.Date.valueOf("2025-12-01"))
  }

  test("ENH-001: DateType with dd-MM-yyyy parses to the expected Spark date") {
    val path = writeGzipFile("fmt_ddMMyyyy.gz", "01-01-2024\n31-12-2025\n")
    val rows = readDate(path, 10, "dd-MM-yyyy").collect()
    rows.map(_.getDate(0)).toSeq shouldBe Seq(
      java.sql.Date.valueOf("2024-01-01"), java.sql.Date.valueOf("2025-12-31"))
  }

  test("ENH-001: TimestampType with compact yyyyMMddHHmmss parses correctly") {
    val path = writeGzipFile("fmt_compact_ts.gz", "20240101120000\n20251231235959\n")
    val df = spark.read.format(FORMAT).option("compression", "gzip")
      .schema(new StructType().add("ts", TimestampType, true,
        new MetadataBuilder().putLong("length", 14).putString("format", "yyyyMMddHHmmss").build()))
      .load(path)
    val rows = df.collect()
    // The native parser treats the wall-clock as UTC, so compare epoch instants (tz-robust)
    // rather than java.sql.Timestamp.valueOf, which would interpret the string in the JVM's
    // local zone and drift by the local offset.
    def utcInstant(s: String) =
      java.time.LocalDateTime.parse(s).toInstant(java.time.ZoneOffset.UTC)
    rows.map(_.getTimestamp(0).toInstant).toSeq shouldBe Seq(
      utcInstant("2024-01-01T12:00:00"), utcInstant("2025-12-31T23:59:59"))
  }

  test("ENH-001: invalid date (2023-02-29 non-leap) is null in PERMISSIVE") {
    // 2023 is not a leap year, so Feb 29 is invalid.
    val path = writeGzipFile("fmt_invalid_permissive.gz", "20230229\n20230101\n")
    val df = spark.read.format(FORMAT).option("compression", "gzip").option("mode", "PERMISSIVE")
      .schema(new StructType().add("dt", DateType, true,
        new MetadataBuilder().putLong("length", 8).putString("format", "yyyyMMdd").build()))
      .load(path)
    val rows = df.collect()
    rows.length shouldBe 2
    rows(0).isNullAt(0) shouldBe true                               // invalid -> null
    rows(1).getDate(0) shouldBe java.sql.Date.valueOf("2023-01-01") // valid
  }

  test("ENH-001: invalid date (2023-02-29 non-leap) raises in FAILFAST") {
    val path = writeGzipFile("fmt_invalid_failfast.gz", "20230229\n")
    val df = readDate(path, 8, "yyyyMMdd", mode = "FAILFAST")
    val ex = intercept[SparkException] {
      df.collect()
    }
    // The native FAILFAST path surfaces as a SparkException through the partition reader.
    messageChain(ex) should not be empty
  }

  // -------------------------------------------------------------------------
  // Per-column timezone support for TimestampType.
  // Compare via the UTC instant (not Timestamp.valueOf) so the JVM's local zone
  // does not perturb the assertion.
  // -------------------------------------------------------------------------
  private def utcInstant(s: String) =
    java.time.LocalDateTime.parse(s).toInstant(java.time.ZoneOffset.UTC)

  private def readTimestamp(
      path: String, len: Int, fmt: String, timezone: Option[String]): org.apache.spark.sql.DataFrame = {
    val mb = new MetadataBuilder().putLong("length", len.toLong).putString("format", fmt)
    timezone.foreach(tz => mb.putString("timezone", tz))
    spark.read.format(FORMAT).option("compression", "gzip")
      .schema(new StructType().add("ts", TimestampType, true, mb.build()))
      .load(path)
  }

  test("TZ: fixed-offset timezone metadata (+05:00) shifts the instant") {
    // Wall-clock 12:00 in +05:00 → instant 07:00:00Z.
    val path = writeGzipFile("tz_fixed_offset.gz", "2024-01-01 12:00:00\n2024-06-15 00:30:00\n")
    val rows = readTimestamp(path, 19, "yyyy-MM-dd HH:mm:ss", Some("+05:00")).collect()
    rows.map(_.getTimestamp(0).toInstant).toSeq shouldBe Seq(
      utcInstant("2024-01-01T07:00:00"), utcInstant("2024-06-14T19:30:00"))
  }

  test("TZ: in-pattern offset token (XXX) reads the offset per row from the data") {
    // Fixed-width records: both rows are 25 bytes, each carrying its own offset, so the
    // per-row offset (DST-correct) comes from the data, not the column metadata.
    val path = writeGzipFile("tz_offset_token.gz", "2024-01-01T12:00:00+05:00\n2024-01-01T12:00:00-06:00\n")
    val rows = readTimestamp(path, 25, "yyyy-MM-dd'T'HH:mm:ssXXX", None).collect()
    rows.map(_.getTimestamp(0).toInstant).toSeq shouldBe Seq(
      utcInstant("2024-01-01T07:00:00"), utcInstant("2024-01-01T18:00:00"))
  }

  test("M2: in-pattern offset token (X) reads a per-row Z (UTC) and sign+HH offset") {
    // X accepts `Z` (→ UTC, offset 0) or sign+HH. A bare-`Z` record is 20 bytes
    // while a sign+HH record is 22 bytes, so the two cases use separate fixed-width
    // files (one per length).
    val zPath = writeGzipFile("tz_token_z.gz", "2024-01-01T12:00:00Z\n")
    val zRows = readTimestamp(zPath, 20, "yyyy-MM-dd'T'HH:mm:ssX", None).collect()
    // `Z` → offset 0 → instant equals the wall-clock as UTC.
    zRows.map(_.getTimestamp(0).toInstant).toSeq shouldBe Seq(utcInstant("2024-01-01T12:00:00"))

    val hhPath = writeGzipFile("tz_token_hh.gz", "2024-01-01T12:00:00+05\n2024-01-01T12:00:00-06\n")
    val hhRows = readTimestamp(hhPath, 22, "yyyy-MM-dd'T'HH:mm:ssX", None).collect()
    // +05 → 07:00Z; -06 → 18:00Z.
    hhRows.map(_.getTimestamp(0).toInstant).toSeq shouldBe Seq(
      utcInstant("2024-01-01T07:00:00"), utcInstant("2024-01-01T18:00:00"))
  }

  test("M2: in-pattern offset token (XX) reads a sign+HHMM offset (+0530)") {
    // XX → `Z` or sign+HHMM (no colon). "+0530" → 5h30m east → instant 06:30Z.
    val path = writeGzipFile("tz_token_xx.gz", "2024-01-01T12:00:00+0530\n2024-01-01T12:00:00-0045\n")
    val rows = readTimestamp(path, 24, "yyyy-MM-dd'T'HH:mm:ssXX", None).collect()
    // +0530 → 12:00 − 5:30 = 06:30Z;  -0045 → 12:00 + 0:45 = 12:45Z.
    rows.map(_.getTimestamp(0).toInstant).toSeq shouldBe Seq(
      utcInstant("2024-01-01T06:30:00"), utcInstant("2024-01-01T12:45:00"))
  }

  test("TZ: default (no token, no metadata) stays UTC") {
    val path = writeGzipFile("tz_default_utc.gz", "2024-01-01 12:00:00\n")
    val rows = readTimestamp(path, 19, "yyyy-MM-dd HH:mm:ss", None).collect()
    rows.map(_.getTimestamp(0).toInstant).toSeq shouldBe Seq(utcInstant("2024-01-01T12:00:00"))
  }

  test("TZ: DST zone (America/Chicago) metadata is rejected with a timezone error") {
    val path = writeGzipFile("tz_dst_reject.gz", "2024-01-01 12:00:00\n")
    val ex = intercept[Exception] {
      readTimestamp(path, 19, "yyyy-MM-dd HH:mm:ss", Some("America/Chicago")).collect()
    }
    messageChain(ex).toLowerCase should include("timezone")
  }
}
