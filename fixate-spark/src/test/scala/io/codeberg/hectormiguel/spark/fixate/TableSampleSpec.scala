package io.codeberg.hectormiguel.spark.fixate

import org.apache.spark.sql.types._

/**
 * Proposal 01 — SupportsPushDownTableSample. The sample is pushed into the native engine as an
 * approximate, deterministic, seed-respecting Bernoulli sample that skips the field parse for
 * discarded rows; Spark removes its own Sample operator (pushTableSample == true).
 */
class TableSampleSpec extends FixateTestBase {

  private val RECLEN = 10
  private def schema: StructType = new StructType()
    .add("id", StringType, nullable = false,
      new MetadataBuilder().putLong("offset", 0).putLong("length", 5).build())
    .add("tag", StringType, nullable = false,
      new MetadataBuilder().putLong("offset", 5).putLong("length", 5).build())

  private def records(n: Int): String = (0 until n).map(i => f"$i%05dXXXXX").mkString

  private def read(path: String) =
    spark.read.format(FORMAT).option("compression", "none").option("record_length", RECLEN.toString)
      .schema(schema).load(path)

  test("sample(fraction) pushes down and keeps ~fraction of the rows") {
    val n = 1000
    val path = writeTextFile("sample.dat", records(n))
    val df = read(path).sample(withReplacement = false, fraction = 0.3, seed = 42L)
    planOf(df) should include("PushedSample") // Spark removed its Sample; ours is in the scan
    val c = df.count()
    // ~300 of 1000; wide band for Bernoulli spread (3σ ≈ ±45).
    c should be >= 240L
    c should be <= 360L
  }

  test("pushed sample is deterministic for a fixed seed") {
    val path = writeTextFile("sample_det.dat", records(800))
    val c1 = read(path).sample(withReplacement = false, fraction = 0.4, seed = 7L).count()
    val c2 = read(path).sample(withReplacement = false, fraction = 0.4, seed = 7L).count()
    c1 shouldBe c2
  }

  test("withReplacement sample is NOT pushed (Spark keeps its own Sample)") {
    val path = writeTextFile("sample_repl.dat", records(200))
    val df = read(path).sample(withReplacement = true, fraction = 0.3, seed = 1L)
    planOf(df) should not include "PushedSample"
  }
}
