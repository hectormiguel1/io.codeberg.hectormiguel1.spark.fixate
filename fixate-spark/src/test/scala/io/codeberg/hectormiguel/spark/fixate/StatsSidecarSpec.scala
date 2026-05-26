package io.codeberg.hectormiguel.spark.fixate

import java.io.{File, FileOutputStream}
import java.util

import scala.jdk.CollectionConverters._

import org.apache.spark.sql.connector.read.colstats.ColumnStatistics
import org.apache.spark.sql.connector.read.Statistics
import org.apache.spark.sql.types._
import org.apache.spark.sql.util.CaseInsensitiveStringMap

/**
 * Proposal 03 Tier B — per-file statistics sidecar surfaced as ColumnStatistics.
 */
class StatsSidecarSpec extends FixateTestBase {

  // id(5 String) + amt(5 Int, null sentinel "XXXXX"). 10-byte records.
  private def schema: StructType = new StructType()
    .add("id", StringType, nullable = false,
      new MetadataBuilder().putLong("offset", 0).putLong("length", 5).build())
    .add("amt", IntegerType, nullable = true,
      new MetadataBuilder().putLong("offset", 5).putLong("length", 5).putString("null_value", "XXXXX").build())

  private val readOpts = Map("record_length" -> "10", "compression" -> "none")

  private def opts(path: String, sidecar: Boolean): CaseInsensitiveStringMap = {
    val m = new util.HashMap[String, String]()
    m.put("path", path); m.put("record_length", "10"); m.put("compression", "none")
    if (sidecar) m.put("statistics_sidecar", "true")
    new CaseInsensitiveStringMap(m)
  }

  private def conf = spark.sparkContext.hadoopConfiguration

  private def colOf(stats: Statistics, name: String): ColumnStatistics =
    stats.columnStats().asScala.collectFirst { case (ref, cs) if ref.fieldNames()(0) == name => cs }.orNull

  test("sidecar generation + load surfaces per-column nullCount and min/max") {
    // amt values 100, 200, null → count 2, nullCount 1, min 100, max 200.
    val path = writeTextFile("sc_basic.dat", "0000100100" + "0000200200" + "00003XXXXX")
    FixateStatsSidecar.generate(spark, path, schema, readOpts)

    val stats = FixateStatistics.estimate(schema, schema, opts(path, sidecar = true), aggregated = false, conf)
    stats.columnStats().size() shouldBe 2

    val amt = colOf(stats, "amt")
    amt.nullCount().getAsLong shouldBe 1L
    amt.min().get() shouldBe Integer.valueOf(100)
    amt.max().get() shouldBe Integer.valueOf(200)

    val id = colOf(stats, "id")
    id.nullCount().getAsLong shouldBe 0L
    id.min().get() shouldBe "00001"
    id.max().get() shouldBe "00003"
  }

  test("a stale sidecar (source changed) is ignored") {
    val path = writeTextFile("sc_stale.dat", "0000100100" + "0000200200")
    FixateStatsSidecar.generate(spark, path, schema, readOpts)
    // Mutate the data file so its length/mtime no longer match the sidecar.
    val fos = new FileOutputStream(new File(path), true)
    try fos.write("0000300300".getBytes("UTF-8")) finally fos.close()

    val stats = FixateStatistics.estimate(schema, schema, opts(path, sidecar = true), aggregated = false, conf)
    stats.columnStats().isEmpty shouldBe true // stale → ignored; Tier A size/rows still stand
    stats.numRows().getAsLong shouldBe 3L
  }

  test("without the statistics_sidecar option no column stats are reported") {
    val path = writeTextFile("sc_off.dat", "0000100100" + "0000200200")
    FixateStatsSidecar.generate(spark, path, schema, readOpts)
    val stats = FixateStatistics.estimate(schema, schema, opts(path, sidecar = false), aggregated = false, conf)
    stats.columnStats().isEmpty shouldBe true
  }

  test("multi-file merge: global min/max across files, summed nullCount") {
    writeTextFile("scm_a.dat", "0000100100" + "00002XXXXX") // amt: 100, null
    writeTextFile("scm_b.dat", "0000300050" + "0000400400") // amt: 50, 400
    val glob = new File(tempDir, "scm_*.dat").getAbsolutePath
    FixateStatsSidecar.generate(spark, glob, schema, readOpts)

    val stats = FixateStatistics.estimate(schema, schema, opts(glob, sidecar = true), aggregated = false, conf)
    val amt = colOf(stats, "amt")
    amt.nullCount().getAsLong shouldBe 1L              // one null across both files
    amt.min().get() shouldBe Integer.valueOf(50)       // global min (numeric, not lexicographic)
    amt.max().get() shouldBe Integer.valueOf(400)      // global max
  }
}
