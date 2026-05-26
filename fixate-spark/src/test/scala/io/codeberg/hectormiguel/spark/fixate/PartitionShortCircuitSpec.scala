package io.codeberg.hectormiguel.spark.fixate

import java.io.File

import org.apache.spark.sql.functions.col
import org.apache.spark.sql.types._

/**
 * Proposal 04 — partition short-circuit. Opt-in via `partition_columns`: a set of columns the
 * user declares CONSTANT per file. When every pushed predicate references only that set, the
 * engine decides each file from its first record, aborting non-matching files without parsing
 * them. The result is identical to per-row filtering (which remains the correctness backstop);
 * these tests assert correctness and that the optimization is enabled exactly when it is safe.
 */
class PartitionShortCircuitSpec extends FixateTestBase {

  // dt(8) + v(2) = 10-byte record. dt is constant within each file.
  private def schema: StructType = new StructType()
    .add("dt", StringType, nullable = false,
      new MetadataBuilder().putLong("offset", 0).putLong("length", 8).build())
    .add("v", StringType, nullable = false,
      new MetadataBuilder().putLong("offset", 8).putLong("length", 2).build())

  private def writeFile(name: String, dt: String, rows: Int): Unit =
    writeTextFile(name, (0 until rows).map(i => dt + f"$i%02d").mkString)

  private def threeFiles(): String = {
    writeFile("part_a.dat", "20250101", 5)
    writeFile("part_b.dat", "20250102", 5)
    writeFile("part_c.dat", "20250103", 5)
    new File(tempDir, "part_*.dat").getAbsolutePath
  }

  private def read(path: String, partitionCols: Option[String]) = {
    var r = spark.read.format(FORMAT).option("compression", "none").option("record_length", "10")
    partitionCols.foreach(c => r = r.option("partition_columns", c))
    r.schema(schema).load(path)
  }

  test("partition filter returns only the matching file's rows (short-circuit enabled)") {
    val path = threeFiles()
    val df = read(path, Some("dt")).filter(col("dt") === "20250102")
    planOf(df) should include("PartitionShortCircuit: true") // enabled: only predicate is on dt
    df.count() shouldBe 5L
    df.select("dt").collect().map(_.getString(0)).toSet shouldBe Set("20250102")
  }

  test("multi-column partition set enables short-circuit when all predicates are within it") {
    val path = threeFiles()
    val df = read(path, Some("dt, v")).filter(col("dt") === "20250101")
    planOf(df) should include("PartitionShortCircuit: true")
    df.count() shouldBe 5L
  }

  test("a non-partition predicate disables short-circuit (still correct via per-row filter)") {
    val path = threeFiles()
    // dt is a partition column but v is not, so an abort on row 1 would be unsafe → disabled.
    val df = read(path, Some("dt")).filter(col("dt") === "20250102" && col("v") === "03")
    planOf(df) should not include "PartitionShortCircuit: true"
    df.count() shouldBe 1L // only 2025010203
    df.collect()(0).getString(0) shouldBe "20250102"
  }

  test("without the partition_columns option the feature stays off") {
    val path = threeFiles()
    val df = read(path, None).filter(col("dt") === "20250103")
    planOf(df) should not include "PartitionShortCircuit"
    df.count() shouldBe 5L // correctness via per-row filtering
  }
}
