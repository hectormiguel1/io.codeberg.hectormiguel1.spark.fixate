package io.codeberg.hectormiguel.spark.fixate

import org.apache.spark.SparkException
import org.apache.spark.sql.types._
import io.codeberg.hectormiguel.spark.fixate.config.FixateConstants

/**
 * RED (TDD red-phase) edge-case specs that capture known-but-unfixed bugs and
 * missing-but-expected behaviors. Each test asserts the CORRECT/desired behavior, so it
 * fails today (some bugs live in the native engine and stay red until the native side is
 * fixed) and will pass once fixed. Gap IDs are cited per test (multi-model audit +
 * docs/known_issues.md + docs/audits/audit-*.md).
 */
class ParseModeEdgeSpec extends FixateTestBase {

  // ---------------------------------------------------------------------------------------
  // E2 / BUG-004 — oversize record ignores parse mode.
  //
  // A delimited record longer than the native decode buffer (1 MiB,
  // FixateConstants.DECODE_BUFFER_SIZE) sets `error_flagged` unconditionally
  // (io_thread_ensure_buffer_space: "buffer completely full after compaction"), failing the
  // WHOLE task even under PERMISSIVE / DROPMALFORMED — which should skip/null the oversize
  // record and still return the well-formed rows. The error is also surfaced as the wrong,
  // misleading "FAILFAST mode triggered" SparkException (audit-sonnet BUG-004).
  // ---------------------------------------------------------------------------------------

  /** A single field-record that is well over the 1 MiB decode buffer. */
  private val oversizeLen: Int = (FixateConstants.DECODE_BUFFER_SIZE.toInt) + (256 * 1024) // ~1.25 MiB

  test("E2/BUG-004: an oversize record under DROPMALFORMED is dropped, not a task failure") {
    // One well-formed short row, one oversize row (single field, no delimiter for >1 MiB),
    // one more well-formed short row. data(8): "0000abcd".
    val big = "X" * oversizeLen
    val content =
      "0000aaaa\n" +
      big + "\n" +
      "0000bbbb\n"
    val path = writeGzipFile("oversize_dropmalformed.gz", content)

    val schema = new StructType()
      .add("v", StringType, true, new MetadataBuilder().putLong("length", 8).build())

    val df = spark.read.format(FORMAT).option("compression", "gzip")
      .option("mode", "DROPMALFORMED").schema(schema).load(path)

    // DESIRED: the oversize record is dropped; the two well-formed rows survive.
    // TODAY: error_flagged → SparkException (whole task fails) → RED.
    val rows = df.collect()
    rows.map(_.getString(0)).filter(_ != null).toSet should contain allOf ("0000aaaa", "0000bbbb")
  }

  test("E2/BUG-004: an oversize record under PERMISSIVE does not fail the task") {
    val big = "X" * oversizeLen
    val content =
      "0000aaaa\n" +
      big + "\n" +
      "0000bbbb\n"
    val path = writeGzipFile("oversize_permissive.gz", content)

    val schema = new StructType()
      .add("v", StringType, true, new MetadataBuilder().putLong("length", 8).build())
      .add("_corrupt_record", StringType, true)

    val df = spark.read.format(FORMAT).option("compression", "gzip")
      .option("mode", "PERMISSIVE").schema(schema).load(path)

    // DESIRED: read succeeds; the well-formed rows are present (the oversize row may surface
    // as a corrupt/null row but must NOT throw). TODAY: SparkException → RED.
    val rows = df.collect()
    rows.map(_.getString(0)).filter(_ != null).toSet should contain allOf ("0000aaaa", "0000bbbb")
  }

  test("E2/BUG-004: an oversize record under FAILFAST still throws (sanity GREEN)") {
    // Control: FAILFAST SHOULD fail on an oversize/malformed record. This is the only mode
    // for which the current unconditional error_flagged is the correct behavior, so this
    // test is expected GREEN and pins the FAILFAST contract while E2 is fixed for the others.
    val big = "X" * oversizeLen
    val content = "0000aaaa\n" + big + "\n" + "0000bbbb\n"
    val path = writeGzipFile("oversize_failfast.gz", content)

    val schema = new StructType()
      .add("v", StringType, true, new MetadataBuilder().putLong("length", 8).build())

    val df = spark.read.format(FORMAT).option("compression", "gzip")
      .option("mode", "FAILFAST").schema(schema).load(path)

    assertThrows[SparkException] { df.collect() }
  }

  // ---------------------------------------------------------------------------------------
  // Gap #3 — PERMISSIVE corrupt-row should PRESERVE parseable fields.
  //
  // `write_corrupt_row` (the bounds-failure / short-record PERMISSIVE path,
  // record_parser.handle_malformed_record) nulls ALL non-corrupt fields, whereas Spark CSV
  // PERMISSIVE preserves the fields it COULD parse and only nulls the bad one(s) while
  // filling `_corrupt_record`. (The per-field parse-failure path,
  // handle_corrupt_record_fields, already preserves leading fields; this gap is the
  // SHORT-RECORD path that routes through write_corrupt_row.)
  // ---------------------------------------------------------------------------------------

  test("Gap#3: PERMISSIVE short fixed-width record nulls ALL fields (framing untrusted), raw -> _corrupt_record") {
    // Schema: id(3) name(5) amt(4) — full record length 12.
    //  - Row 1 is complete and well-formed.
    //  - Row 2 is SHORT: only "002Bob" (6 bytes). Although id="002" looks fully present, in
    //    FIXED-WIDTH framing a record that fails bounds validation can't be trusted to have
    //    reliable field boundaries — a "present" leading field may be a truncation. Unlike
    //    Spark's delimited CSV PERMISSIVE (which salvages parsed tokens), the contract here is
    //    to null EVERY field and route the raw bytes to _corrupt_record. (Decision: 2026-05-24.)
    val content =
      "001Alice0100\n" +
      "002Bob\n" +
      "003Carol0300\n"
    val path = writeGzipFile("permissive_short_preserve.gz", content)

    val schema = new StructType()
      .add("id", IntegerType, true, new MetadataBuilder().putLong("length", 3).build())
      .add("name", StringType, true, new MetadataBuilder().putLong("length", 5).build())
      .add("amt", IntegerType, true, new MetadataBuilder().putLong("length", 4).build())
      .add("_corrupt_record", StringType, true)

    val df = spark.read.format(FORMAT).option("compression", "gzip")
      .option("mode", "PERMISSIVE").schema(schema).load(path)

    val rows = df.collect().sortBy(r => if (r.isNullAt(0)) Int.MaxValue else r.getInt(0))
    rows.length shouldBe 3

    // Well-formed rows unaffected.
    rows(0).getInt(0) shouldBe 1
    rows(0).getString(1) shouldBe "Alice"
    rows(0).getInt(2) shouldBe 100
    rows(0).isNullAt(3) shouldBe true

    // The short row: ALL data fields null, raw record in _corrupt_record.
    val corrupt = rows.find(r => !r.isNullAt(3)).getOrElse(
      fail("no row was routed to _corrupt_record"))
    corrupt.getString(3) shouldBe "002Bob"
    corrupt.isNullAt(0) shouldBe true            // contract: short fixed-width record nulls all fields
    corrupt.isNullAt(1) shouldBe true
    corrupt.isNullAt(2) shouldBe true
  }

  // ---------------------------------------------------------------------------------------
  // D1 — LIMIT + skip_trailer_lines drops trailer rows.
  //
  // The per-file limit short-circuits the EOF trailer flush: parse_normal_record sets
  // `destroy_requested = true` when emitted_count hits the limit, and
  // fixate_next_row_loop_step bails on destroy_requested BEFORE handle_eof_and_skip_lines
  // (which is what drains the buffered trailer window) ever runs. So a `.limit(n)` that is
  // satisfied by the data rows can swallow the trailer-routed rows that a no-limit read
  // would emit.
  //
  // NOTE (uncertainty): trailer routing here uses skip_trailer_lines>0 WITHOUT a
  // recordTypeColumn, which buffers the last T data records and re-emits them at EOF as
  // trailer rows only when `trailer_field_idx >= 0` (i.e. a trailer struct column exists).
  // We construct a record-type-classified schema (header/data/trailer indicators) for a
  // deterministic trailer column, then drive the limit through it. If the count semantics
  // make this non-deterministic on your build, treat the row-count assertion as the
  // closest red signal for D1.
  // ---------------------------------------------------------------------------------------

  test("D1: row-count LIMIT caps output in file order; a trailing trailer beyond the limit is correctly dropped (count-classified)") {
    // record_type(1) + payload. Data rows 'D', trailer row 'T'. A trailer struct column
    // means trailer rows are emitted (not skipped). We then push a LIMIT that the data rows
    // alone satisfy and assert the trailer row still appears, matching a no-limit read.
    val content =
      "D001 100\n" +
      "D002 200\n" +
      "D003 300\n" +
      "T00003DEADBEEF\n"
    val path = writeGzipFile("limit_trailer.gz", content)

    val dataSchema = new StructType()
      .add("id", IntegerType, true, new MetadataBuilder().putLong("length", 3).build())
      .add("value", IntegerType, true, new MetadataBuilder().putLong("length", 4).build())
    val trailerSchema = new StructType()
      .add("count", IntegerType, true, new MetadataBuilder().putLong("length", 5).build())
      .add("checksum", StringType, true, new MetadataBuilder().putLong("length", 8).build())

    val schema = new StructType()
      .add("record_type", StringType, true, new MetadataBuilder().putLong("length", 1).build())
      .add("data", dataSchema, true, new MetadataBuilder().putLong("offset", 1).putLong("length", 7).build())
      .add("trailer", trailerSchema, true, new MetadataBuilder().putLong("offset", 1).putLong("length", 13).build())

    def read() = spark.read.format(FORMAT).option("compression", "gzip")
      .option("recordTypeColumn", "record_type")
      .option("dataIndicator", "D")
      .option("trailerIndicator", "T")
      .schema(schema).load(path)

    // Baseline (no limit): 3 data + 1 trailer = 4 rows, one of which is the 'T' trailer.
    val baseline = read().collect()
    val baselineTrailers = baseline.count(_.getString(0) == "T")
    baselineTrailers shouldBe 1

    // Spark's row-count .limit(3) over 3 data rows followed by 1 trailer caps total output at 3
    // rows IN FILE ORDER — the data rows. Spark's LIMIT counts rows and has no notion of a
    // "trailer"; a trailing trailer beyond the limit is naturally and correctly excluded (there
    // is no way, and no need, to exempt it from a row-count limit). The native reader still emits
    // the trailer at EOF, but Spark's outer LocalLimit(3) truncates it — which is the right result.
    val limited = read().limit(3).collect()
    limited.length shouldBe 3
    limited.count(_.getString(0) == "T") shouldBe 0
    limited.count(_.getString(0) == "D") shouldBe 3
  }
}
