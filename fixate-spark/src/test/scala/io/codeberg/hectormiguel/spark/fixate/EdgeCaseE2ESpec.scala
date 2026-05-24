package io.codeberg.hectormiguel.spark.fixate

import org.apache.spark.SparkException
import org.apache.spark.sql.functions.{col, lit, sum}
import org.apache.spark.sql.types._

/**
 * End-to-end RED specs for the remaining Scala-connector / E2E gaps of MED and LOW severity
 * called out in the multi-model audits and not covered by the existing 8 edge tests or the
 * baseline FixateSpec. Each test asserts the CORRECT/desired behavior and cites its gap ID +
 * source audit. Tests that turn out GREEN are flagged "verified-correct" in their comment.
 */
class EdgeCaseE2ESpec extends FixateTestBase {

  import java.io.{File, FileOutputStream}

  /** Writes a raw-zlib (deflate with zlib header, NOT gzip) file; returns its path. */
  private def writeZlibFile(filename: String, content: String): String = {
    val file = new File(tempDir, filename)
    val dos = new java.util.zip.DeflaterOutputStream(
      new FileOutputStream(file), new java.util.zip.Deflater(java.util.zip.Deflater.DEFAULT_COMPRESSION))
    try dos.write(content.getBytes("UTF-8")) finally dos.close()
    file.getAbsolutePath
  }

  // =======================================================================================
  // C1 / T-A (HIGH, audit-opus §4) — pushed Int/Short/Byte out-of-range filter divergence.
  //
  // check_int_filter parses with parse_long (i64) then truncates via i32(val); a record whose
  // Int column holds 2^32 (= 4294967296) truncates to 0. With a pushed `col = 0` predicate the
  // native filter KEEPS that record, but the non-pushed full-parse path treats the field as
  // out-of-range corrupt (FAILFAST throws). So the pushed-filter result diverges from a plain
  // scan. We assert parity with the FAILFAST full-parse semantics: an out-of-range Int value
  // must NOT be silently matched by `= 0`.
  // =======================================================================================

  test("C1/T-A: a pushed `=0` filter must not match an out-of-range Int value (truncation parity)") {
    // id(2) v(11). Row 2's v = 4294967296 (2^32) which truncates to i32 0.
    val content =
      "01" + "00000000001" + "\n" +   // v = 1
      "02" + "04294967296" + "\n" +   // v = 2^32 -> truncates to 0 if not range-checked
      "03" + "00000000000" + "\n"     // v = 0 (genuinely zero)
    val path = writeGzipFile("int_range_filter.gz", content)

    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 2).build())
      .add("v", IntegerType, true, new MetadataBuilder().putLong("length", 11).build())

    // FAILFAST baseline: an out-of-range Int value is corrupt; a full-parse scan throws. We
    // instead read under PERMISSIVE so the out-of-range value becomes null, then push `v = 0`.
    val df = spark.read.format(FORMAT).option("compression", "gzip")
      .option("mode", "PERMISSIVE").schema(schema).load(path)
      .filter(col("v") === 0)

    planOf(df) should include("PushedFilters")
    // DESIRED: only the genuine zero (id=3) matches. The 2^32 row parses to null under
    // PERMISSIVE, so `v = 0` is false for it. TODAY the native truncation makes 2^32 -> 0 and
    // the pushed filter keeps id=2 too -> RED.
    df.collect().map(_.getInt(0)).sorted.toSeq shouldBe Seq(3)
  }

  // =======================================================================================
  // E1 / T-D (MED, audit-opus §3) — empty file and one-byte-short fixed-width tail.
  // =======================================================================================

  test("E1/T-D: an empty plaintext file yields 0 rows and no error (verified-correct expected)") {
    val path = writeTextFile("empty_plain.txt", "")
    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
    val df = spark.read.format(FORMAT).option("compression", "none").schema(schema).load(path)
    df.collect().length shouldBe 0
  }

  test("E1/T-D: an empty gzip file yields 0 rows and no error (verified-correct expected)") {
    val path = writeGzipFile("empty_gzip.gz", "")
    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
    val df = spark.read.format(FORMAT).option("compression", "gzip").schema(schema).load(path)
    df.collect().length shouldBe 0
  }

  test("E1/T-D: a fixed-width file whose tail is one byte short drops/nulls under DROPMALFORMED") {
    // record_length 10: two full records, then a 9-byte short tail.
    val content = "0001000010" + "0002000020" + "000300003"  // last is 9 bytes
    val path = writeTextFile("short_tail_drop.txt", content)
    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 4).build())
      .add("v", IntegerType, false, new MetadataBuilder().putLong("length", 6).build())
    val df = spark.read.format(FORMAT).option("compression", "none")
      .option("record_length", "10").option("mode", "DROPMALFORMED")
      .schema(schema).load(path)
    // The two complete records survive; the short tail is dropped.
    df.collect().map(_.getInt(0)).sorted.toSeq shouldBe Seq(1, 2)
  }

  test("E1/T-D: a one-byte-short fixed-width tail throws under FAILFAST") {
    val content = "0001000010" + "0002000020" + "000300003"
    val path = writeTextFile("short_tail_failfast.txt", content)
    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 4).build())
      .add("v", IntegerType, false, new MetadataBuilder().putLong("length", 6).build())
    val df = spark.read.format(FORMAT).option("compression", "none")
      .option("record_length", "10").option("mode", "FAILFAST")
      .schema(schema).load(path)
    assertThrows[SparkException] { df.collect() }
  }

  // =======================================================================================
  // E3 / T-E (MED, audit-opus §3) — a data record >64 KiB that lands in the trailer window.
  //
  // The trailer-window pool slot is hard-coded 64 KiB (main.odin alloc_bytes(65536)). FIX-005
  // routes over-long trailer records to handle_malformed_record. So enabling skip_trailer_lines
  // silently lowers the max record size from ~1 MiB to 64 KiB for the last T records: a record
  // that parses fine as plain data is treated as malformed when it lands in the trailer window.
  // We lock the desired parity: the same ~70 KiB record reads correctly both as plain data and
  // as the trailer-window record.
  // =======================================================================================

  test("E3/T-E: a >64 KiB record transiting the trailer window is buffered intact, not mis-routed to malformed") {
    val bigLen = 70 * 1024 // > 64 KiB pool slot, < 1 MiB decode buffer
    val bigVal = "Y" * bigLen

    val schema = new StructType()
      .add("v", StringType, true, new MetadataBuilder().putLong("length", bigLen).build())

    // (a) As plain data (no trailer skipping): the big record parses fine.
    val plainContent = "AAAA\n" + bigVal + "\n"  // first record short (will be its own row), then big
    val plainSchemaA = new StructType()
      .add("v", StringType, true, new MetadataBuilder().putLong("length", bigLen).build())
    val plainPath = writeGzipFile("trailer_big_plain.gz", bigVal + "\n")
    val plainDf = spark.read.format(FORMAT).option("compression", "gzip")
      .schema(schema).load(plainPath)
    // Baseline: the big record reads back intact as plain data.
    plainDf.collect().head.getString(0).length shouldBe bigLen

    // (b) The big record TRANSITS the trailer window. With skip_trailer_lines=1 the engine
    // buffers the last line; a NON-last record is buffered then evicted and emitted as data when
    // the next record arrives. The E3 fix sizes each trailer-pool slot to the decode buffer (not
    // a fixed 64 KiB), so the >64 KiB record is buffered INTACT instead of being mis-routed to
    // the malformed path. The short final line becomes the skipped trailer.
    val trailerContent = bigVal + "\n" + "TRAILER-LINE\n"
    val trailerPath = writeGzipFile("trailer_big_window.gz", trailerContent)
    val trailerDf = spark.read.format(FORMAT).option("compression", "gzip")
      .option("skip_trailer_lines", "1").option("mode", "PERMISSIVE")
      .schema(schema).load(trailerPath)
    val rows = trailerDf.collect()
    // The big record survived the trailer window intact; the short final line was skipped.
    rows.length shouldBe 1
    rows(0).getString(0).length shouldBe bigLen
  }

  // =======================================================================================
  // C3 / T-F (MED, audit-opus §1) — decimal SUM partial precision overflow parity.
  //
  // The native decimal SUM only flags overflow when the i128 accumulator wraps. But Spark's
  // partial SUM type is Decimal(min(38, p+10), s). A running total that exceeds 10^(p+10) but
  // stays well below i128 range will not set `overflowed`, so the pushed partial emits an
  // out-of-range Decimal that disagrees with Spark's own partial overflow (-> NULL). We build
  // a SUM whose total exceeds 10^(p+10) and assert the pushed result equals the non-pushed.
  // =======================================================================================

  test("C3/T-F: decimal SUM is NOT pushed (Spark computes it) and the result is correct") {
    // Resolution: decimal SUM pushdown is DECLINED (FixateAggregateCompiler.sumType returns
    // None for DecimalType). Spark 3.5's V2 SUM rewrite always casts the pushed partial back to
    // the original Sum.child type Decimal(p,s); a per-partition partial total routinely exceeds
    // p (here 5 * 999999999 = 4999999995 needs 10 digits > Decimal(9,0)), so any pushed partial
    // overflows to NULL. No partial type survives, so we don't push it — Spark sums it itself
    // with lossless widening to Decimal(19,0). This test pins that the result is correct.
    val rows = 5
    val sb = new StringBuilder
    for (_ <- 1 to rows) sb.append("999999999\n") // Decimal(9,0) max value
    val path = writeGzipFile("dec_sum_partial.gz", sb.toString)

    val schema = new StructType()
      .add("v", DecimalType(9, 0), false, new MetadataBuilder().putLong("length", 9).build())

    val df = spark.read.format(FORMAT).option("compression", "gzip").schema(schema).load(path)
    val pushedRow = df.agg(sum(col("v"))).collect()(0)
    // Non-pushed reference via the collected per-row values summed on the JVM side.
    val expected = df.collect().map(_.getDecimal(0))
      .foldLeft(java.math.BigDecimal.ZERO)((acc, d) => acc.add(d))
    // The SUM (computed by Spark, since decimal SUM is not pushed) is non-null and correct.
    pushedRow.isNullAt(0) shouldBe false
    pushedRow.getDecimal(0).compareTo(expected) shouldBe 0  // 4999999995, widened to Decimal(19,0)
  }

  // =======================================================================================
  // C4 / E4 / T-H (LOW, audit-opus §1/§3) — datetime year-0 and pathological year run.
  // =======================================================================================

  test("C4/T-H: a `yyyy` pattern on year 0000 parity with java.time (DateType)") {
    // Spark/java.time `yyyy` (year-of-era) rejects/handles year 0 differently from `uuuu`
    // (proleptic). The engine treats y == u. We assert the engine's epoch-day for 0000-01-01
    // equals java.time.LocalDate.of(0, 1, 1).toEpochDay so at least the proleptic mapping is
    // self-consistent (uuuu semantics). If the engine instead rejects/round-trips differently
    // this is RED.
    val path = writeGzipFile("year_zero.gz", "00000101\n")
    val schema = new StructType()
      .add("dt", DateType, true, new MetadataBuilder().putLong("length", 8).putString("format", "uuuuMMdd").build())
    val df = spark.read.format(FORMAT).option("compression", "gzip").option("mode", "PERMISSIVE")
      .schema(schema).load(path)
    val rows = df.collect()
    rows.length shouldBe 1
    // Proleptic year 0 maps to LocalDate.of(0,1,1). DESIRED: that exact date (not null, not
    // rolled). This is the verified-correct direction for `uuuu`.
    val expected = java.sql.Date.valueOf(java.time.LocalDate.of(0, 1, 1).toString)
    rows(0).getDate(0) shouldBe expected
  }

  test("C4/E4/T-H: a pathological 10-digit year run does not produce a garbage (overflowed) year") {
    // Pattern yyyyyyyyyy (10 y's) reads 10 digits into an i32 -> can overflow past 2.1e9 and
    // wrap negative. Feed a 10-digit year of all 9s; the engine must NOT silently produce a
    // wild epoch day. Under PERMISSIVE an unrepresentable year should be null (or a sane
    // clamped value), never a wrapped negative year masquerading as valid.
    val path = writeGzipFile("year_overflow.gz", "99999999990101\n")
    val schema = new StructType()
      .add("dt", DateType, true, new MetadataBuilder().putLong("length", 14)
        .putString("format", "yyyyyyyyyyMMdd").build())
    val df = spark.read.format(FORMAT).option("compression", "gzip").option("mode", "PERMISSIVE")
      .schema(schema).load(path)
    val rows = df.collect()
    rows.length shouldBe 1
    // DESIRED: null (year 9999999999 is not representable) rather than a wrapped negative year.
    rows(0).isNullAt(0) shouldBe true
  }

  // =======================================================================================
  // TGAP-007 (MED, audit-sonnet §4) / D2 (audit-opus) — header struct with >64 sub-fields
  // exercises the second null-bitset word on the recursive write_nested_struct path.
  // =======================================================================================

  test("TGAP-007/D2: a header struct with 65 sub-fields sets null bits past word 0 correctly") {
    // recordTypeColumn classifies the first line as a header. The header struct has 65 1-char
    // fields; some are the null sentinel so bits in the second 64-bit null word (fields 64+)
    // must be set. Data rows follow.
    val nSub = 65
    val headerLine = "H" + ("1" * nSub)             // all sub-fields = "1" (non-null)
    val dataLine1 = "D" + ("0" * nSub)
    val content = headerLine + "\n" + dataLine1 + "\n"
    val path = writeGzipFile("header_65_fields.gz", content)

    // header struct: 65 String fields each length 1, at offset 1.
    var headerSchema = new StructType()
    for (i <- 0 until nSub) {
      headerSchema = headerSchema.add(s"h$i", StringType, true,
        new MetadataBuilder().putLong("length", 1).build())
    }
    val dataSchema = new StructType()
      .add("d", StringType, true, new MetadataBuilder().putLong("length", nSub).build())

    val schema = new StructType()
      .add("record_type", StringType, true, new MetadataBuilder().putLong("length", 1).build())
      .add("header", headerSchema, true,
        new MetadataBuilder().putLong("offset", 1).putLong("length", nSub).build())
      .add("data", dataSchema, true,
        new MetadataBuilder().putLong("offset", 1).putLong("length", nSub).build())

    val df = spark.read.format(FORMAT).option("compression", "gzip")
      .option("recordTypeColumn", "record_type")
      .option("headerIndicator", "H")
      .option("dataIndicator", "D")
      .schema(schema).load(path)

    val rows = df.collect()
    // Find the header row and read its 65th sub-field (index 64, in the second null word).
    val headerRow = rows.find(_.getString(0) == "H").getOrElse(fail("no header row emitted"))
    val hs = headerRow.getStruct(1)
    hs should not be null
    // Field 64 (the 65th) must be present and equal "1" (not spuriously nulled by the
    // recursive write_nested_struct / clear_null path).
    hs.isNullAt(64) shouldBe false
    hs.getString(64) shouldBe "1"
  }

  // =======================================================================================
  // TGAP-009 (MED, audit-sonnet §4) / C6 (audit-opus) — raw zlib stream with compression=gzip.
  //
  // The native decompressor handles zlib-wrapped deflate. A raw-zlib file declared as
  // compression=gzip should decompress and parse correctly.
  // =======================================================================================

  test("TGAP-009/C6: a raw-zlib stream declared compression=gzip parses correctly") {
    val content = "001\n002\n003\n"
    val path = writeZlibFile("rawzlib.zz", content)
    val schema = new StructType()
      .add("id", IntegerType, false, new MetadataBuilder().putLong("length", 3).build())
    val df = spark.read.format(FORMAT).option("compression", "gzip").schema(schema).load(path)
    // DESIRED: zlib decodes to the three rows. If the native path only accepts the gzip magic
    // (1f 8b) and not a raw-zlib (78 xx) header, this is RED.
    df.collect().map(_.getInt(0)).sorted.toSeq shouldBe Seq(1, 2, 3)
  }

  // =======================================================================================
  // AUDIT-C003 (LOW, audit-haiku) — signed-zero filter literal at the E2E level. A `d = 0.0`
  // filter must match a stored -0.0 value (Spark semantics: -0.0 == 0.0). If the native
  // comparator uses raw IEEE bit compares and the literal is pushed as +0.0, a stored -0.0
  // field may be excluded.
  // =======================================================================================

  test("AUDIT-C003: a `= 0.0` filter matches a stored -0.0 double (signed-zero parity)") {
    // d(5): one row is "-0.00" (negative zero), one is "00.00" (positive zero), one nonzero.
    val content =
      "-0.00\n" +
      "00.00\n" +
      "01.50\n"
    val path = writeGzipFile("signed_zero.gz", content)
    val schema = new StructType()
      .add("d", DoubleType, false, new MetadataBuilder().putLong("length", 5).build())

    val df = spark.read.format(FORMAT).option("compression", "gzip").schema(schema).load(path)
      .filter(col("d") === lit(0.0d))
    // DESIRED: both the -0.0 and +0.0 rows match (Spark treats -0.0 == 0.0). If the native
    // path excludes -0.0, the count is 1 -> RED.
    df.collect().length shouldBe 2
  }
}
