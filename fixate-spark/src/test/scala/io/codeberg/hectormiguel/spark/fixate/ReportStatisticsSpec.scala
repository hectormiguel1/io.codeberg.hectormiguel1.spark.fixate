package io.codeberg.hectormiguel.spark.fixate

import java.io.{File, FileOutputStream}
import java.util
import java.util.zip.{Deflater, DeflaterOutputStream}

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.types._
import org.apache.spark.sql.util.CaseInsensitiveStringMap

/**
 * Proposal 03 / Tier A — SupportsReportStatistics.
 *
 * Verifies the driver-side size/row estimate: exact rows for fixed-width plaintext and for
 * single-member gzip (via the ISIZE trailer, no inflate), header/trailer subtraction, the
 * delimited "omit numRows" contract, the aggregate-pushdown branch, and that the estimate
 * actually reaches Catalyst's plan statistics.
 */
class ReportStatisticsSpec extends FixateTestBase {

  // 10-byte fixed-width record: 5-digit id + 5-char tag, no delimiter.
  private val RECLEN = 10
  private def fixedSchema: StructType = new StructType()
    .add("id", StringType, nullable = false,
      new MetadataBuilder().putLong("offset", 0).putLong("length", 5).build())
    .add("tag", StringType, nullable = false,
      new MetadataBuilder().putLong("offset", 5).putLong("length", 5).build())

  private def records(n: Int): String = (0 until n).map(i => f"$i%05dABCDE").mkString

  private def opts(path: String, extra: (String, String)*): CaseInsensitiveStringMap = {
    val m = new util.HashMap[String, String]()
    m.put("path", path)
    extra.foreach { case (k, v) => m.put(k, v) }
    new CaseInsensitiveStringMap(m)
  }

  private def conf = spark.sparkContext.hadoopConfiguration

  test("Tier A: exact row count for fixed-width plaintext") {
    val n = 100
    val path = writeTextFile("plain_stats.dat", records(n))
    val fileLen = new File(path).length()
    val schema = fixedSchema

    val stats = FixateStatistics.estimate(
      schema, schema, opts(path, "record_length" -> RECLEN.toString, "compression" -> "none"),
      aggregated = false, conf)

    stats.numRows().isPresent shouldBe true
    stats.numRows().getAsLong shouldBe n.toLong
    // sizeInBytes is the uncompressed footprint (== file size for plaintext) with a small overhead bias.
    stats.sizeInBytes().isPresent shouldBe true
    stats.sizeInBytes().getAsLong should be >= fileLen
  }

  test("Tier A: exact row count for single-member gzip via ISIZE (no inflate)") {
    val n = 250
    val content = records(n)
    val path = writeGzipFile("gzip_stats.dat.gz", content)
    val schema = fixedSchema

    val stats = FixateStatistics.estimate(
      schema, schema, opts(path, "record_length" -> RECLEN.toString, "compression" -> "gzip"),
      aggregated = false, conf)

    stats.numRows().isPresent shouldBe true
    stats.numRows().getAsLong shouldBe n.toLong
    // Uncompressed size recovered from the gzip ISIZE trailer == content length.
    stats.sizeInBytes().getAsLong should be >= content.length.toLong
  }

  test("Tier A: header/trailer rows are subtracted from the data-row count") {
    val n = 100
    val path = writeTextFile("ht_stats.dat", records(n))
    val schema = fixedSchema

    val stats = FixateStatistics.estimate(
      schema, schema,
      opts(path, "record_length" -> RECLEN.toString, "compression" -> "none",
        "skip_header_lines" -> "1", "skip_trailer_lines" -> "1"),
      aggregated = false, conf)

    // 100 records minus 1 header + 1 trailer row = 98 data rows.
    stats.numRows().getAsLong shouldBe (n - 2).toLong
  }

  test("Tier A: delimited mode omits numRows but still reports a size") {
    val path = writeTextFile("delim_stats.dat", (0 until 50).map(i => s"row_$i").mkString("\n"))
    val schema = new StructType().add("line", StringType, nullable = true,
      new MetadataBuilder().putLong("offset", 0).putLong("length", 8).build())

    val stats = FixateStatistics.estimate(
      schema, schema, opts(path, "compression" -> "none"), // record_length defaults to 0 (delimited)
      aggregated = false, conf)

    stats.numRows().isPresent shouldBe false
    stats.sizeInBytes().isPresent shouldBe true
    stats.sizeInBytes().getAsLong should be > 0L
  }

  test("Tier A: aggregate-pushdown branch reports one row per file") {
    val path = writeTextFile("agg_stats.dat", records(100))
    val schema = fixedSchema

    val stats = FixateStatistics.estimate(
      schema, schema, opts(path, "record_length" -> RECLEN.toString, "compression" -> "none"),
      aggregated = true, conf)

    // One partial-aggregate row per file/partition — not the 100 data rows.
    stats.numRows().getAsLong shouldBe 1L
    stats.sizeInBytes().getAsLong should be > 0L
  }

  test("Tier A: estimate reaches Catalyst plan statistics (rowCount + bounded size)") {
    val n = 100
    val path = writeTextFile("plan_stats.dat", records(n))
    val df = spark.read.format(FORMAT)
      .option("compression", "none")
      .option("record_length", RECLEN.toString)
      .schema(fixedSchema)
      .load(path)

    val planStats = df.queryExecution.optimizedPlan.stats
    // Before this change the relation reported defaultSizeInBytes (Long.MaxValue) and no rowCount.
    planStats.rowCount shouldBe Some(BigInt(n))
    planStats.sizeInBytes should be < BigInt(Long.MaxValue)
  }

  // ---- Cross-validation: the estimate must match what the native engine actually parses ----

  private def readFixate(path: String, compression: String): DataFrame =
    spark.read.format(FORMAT)
      .option("compression", compression)
      .option("record_length", RECLEN.toString)
      .schema(fixedSchema)
      .load(path)

  test("Tier A: estimated numRows equals the actual native-scanned row count (plaintext)") {
    val n = 137
    val path = writeTextFile("xval_plain.dat", records(n))
    val estimated = FixateStatistics.estimate(
      fixedSchema, fixedSchema, opts(path, "record_length" -> RECLEN.toString, "compression" -> "none"),
      aggregated = false, conf).numRows()
    estimated.isPresent shouldBe true
    estimated.getAsLong shouldBe readFixate(path, "none").count()
  }

  test("Tier A: estimated numRows equals the actual native-scanned row count (gzip ISIZE)") {
    val n = 321
    val path = writeGzipFile("xval_gzip.dat.gz", records(n))
    val estimated = FixateStatistics.estimate(
      fixedSchema, fixedSchema, opts(path, "record_length" -> RECLEN.toString, "compression" -> "gzip"),
      aggregated = false, conf).numRows()
    estimated.isPresent shouldBe true
    estimated.getAsLong shouldBe readFixate(path, "gzip").count()
  }

  test("Tier A: rows and size sum across multiple files (glob)") {
    val counts = Seq(40, 55, 70)
    counts.zipWithIndex.foreach { case (c, i) => writeTextFile(s"multi_$i.dat", records(c)) }
    val globPath = new File(tempDir, "multi_*.dat").getAbsolutePath
    val stats = FixateStatistics.estimate(
      fixedSchema, fixedSchema, opts(globPath, "record_length" -> RECLEN.toString, "compression" -> "none"),
      aggregated = false, conf)
    stats.numRows().getAsLong shouldBe counts.sum.toLong
    stats.sizeInBytes().getAsLong should be >= (counts.sum * RECLEN).toLong
  }

  test("Tier A: raw zlib (no gzip ISIZE trailer) falls back — numRows omitted, size estimated") {
    val content = records(200)
    val file = new File(tempDir, "raw_zlib.dat.z")
    // Default Deflater emits a zlib stream (0x78 header), NOT gzip (0x1f 0x8b) — so there is no
    // ISIZE trailer to read; the estimator must fall back to a ratio guess and omit numRows.
    val out = new DeflaterOutputStream(new FileOutputStream(file), new Deflater(Deflater.DEFAULT_COMPRESSION))
    try out.write(content.getBytes("UTF-8")) finally out.close()
    val path = file.getAbsolutePath

    val stats = FixateStatistics.estimate(
      fixedSchema, fixedSchema, opts(path, "record_length" -> RECLEN.toString, "compression" -> "gzip"),
      aggregated = false, conf)
    stats.numRows().isPresent shouldBe false              // ratio guess is untrustworthy → omitted
    stats.sizeInBytes().getAsLong should be > 0L
    // The engine still inflates raw zlib, so an actual read works (the count is real here).
    readFixate(path, "gzip").count() shouldBe 200L
  }

  test("Tier A ROI: a small fixed-width side is broadcast in a join (was sort-merge before stats)") {
    val left = writeTextFile("join_left.dat", records(50))
    val right = writeTextFile("join_right.dat", records(50))
    val prevAqe = spark.conf.getOption("spark.sql.adaptive.enabled")
    spark.conf.set("spark.sql.adaptive.enabled", "false") // deterministic physical plan
    try {
      val a = readFixate(left, "none")
      val b = readFixate(right, "none")
      val joined = a.join(b, a("id") === b("id"))
      val plan = joined.queryExecution.executedPlan.toString
      // Both sides report ~hundreds of bytes (< 10 MB autoBroadcast threshold), so the planner
      // picks a broadcast join. With the old Long.MaxValue size it would have been SortMergeJoin.
      plan should include("BroadcastHashJoin")
    } finally {
      prevAqe match {
        case Some(v) => spark.conf.set("spark.sql.adaptive.enabled", v)
        case None    => spark.conf.unset("spark.sql.adaptive.enabled")
      }
    }
  }
}
