package io.codeberg.hectormiguel.spark.fixate

import java.io.File
import java.util

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.connector.expressions.{Expression, Expressions}
import org.apache.spark.sql.connector.expressions.filter.Predicate
import org.apache.spark.sql.connector.read.PartitionReader
import org.apache.spark.sql.types._
import org.apache.spark.sql.util.CaseInsensitiveStringMap

import io.codeberg.hectormiguel.spark.fixate.compiler.FixateAggSpec

/**
 * Proposal 02 (SupportsRuntimeV2Filtering) × Proposal 04 (partition short-circuit) — LEVERAGING a
 * runtime V2 predicate to skip whole files. A runtime `In` filter (what Spark delivers from the
 * broadcast side of a star-schema join) on a column the user declared constant per file lets the
 * engine decide each file from its FIRST record, aborting non-matching files unparsed — not merely
 * filtering rows. Because Spark only injects runtime filters at execution time, these tests drive
 * the same `Scan.filter()` entry point Spark uses, then read the batch directly.
 *
 * The decisive (white-box) check uses a file that violates the "constant per file" contract — its
 * first record fails the filter but a later record would pass it. Whole-file skip drops the hidden
 * record; per-row filtering returns it. That divergence is what proves the file was actually
 * skipped rather than merely row-filtered.
 */
class RuntimeFilterSpec extends FixateTestBase {

  // dt(8) + v(2) = 10-byte record; dt is the (declared) constant-per-file partition column.
  private def schema: StructType = new StructType()
    .add("dt", StringType, nullable = false,
      new MetadataBuilder().putLong("offset", 0).putLong("length", 8).build())
    .add("v", StringType, nullable = false,
      new MetadataBuilder().putLong("offset", 8).putLong("length", 2).build())

  private def opts(path: String, partCols: Option[String]): CaseInsensitiveStringMap = {
    val m = new util.HashMap[String, String]()
    m.put("path", path); m.put("record_length", "10"); m.put("compression", "none")
    partCols.foreach(c => m.put("partition_columns", c))
    new CaseInsensitiveStringMap(m)
  }

  private def scan(
      path: String, partCols: Option[String],
      pushed: Array[Predicate] = Array.empty, agg: Option[FixateAggSpec] = None): FixateScan =
    new FixateScan(schema, schema, opts(path, partCols), -1, pushed, agg,
      0.0, 0L, partitionShortCircuit = false, partitionColumns = partCols.toSet)

  private def inOf(colName: String, values: String*): Predicate =
    new Predicate("IN", (Expressions.column(colName) +:
      values.map(Expressions.literal(_): Expression)).toArray)

  /** Reads the whole scan through its batch (the path Spark's BatchScanExec drives) and counts rows. */
  private def countRows(s: FixateScan): Int = {
    val batch = s.toBatch()
    val factory = batch.createReaderFactory()
    var c = 0
    batch.planInputPartitions().foreach { p =>
      val r: PartitionReader[InternalRow] = factory.createReader(p)
      try while (r.next()) c += 1 finally r.close()
    }
    c
  }

  // Distinct "tri_" prefix so the glob never matches rf_hidden.dat (the shared tempDir holds files
  // from every test in this suite).
  private def threeFiles(): String = {
    writeTextFile("tri_a.dat", (0 until 5).map(i => "20250101" + f"$i%02d").mkString)
    writeTextFile("tri_b.dat", (0 until 5).map(i => "20250102" + f"$i%02d").mkString)
    writeTextFile("tri_c.dat", (0 until 5).map(i => "20250103" + f"$i%02d").mkString)
    new File(tempDir, "tri_*.dat").getAbsolutePath
  }

  // A file that breaks the constant-per-file contract: row 0 is dt=20250109 (won't match a filter
  // for 20250102), but row 1 hides dt=20250102. Used to observe whether the file was skipped.
  private def hiddenFile(): String =
    writeTextFile("rf_hidden.dat", "20250109" + "00" + "20250102" + "01" + "20250109" + "02")

  test("a runtime In on the partition column returns only the matching file's rows") {
    val s = scan(threeFiles(), Some("dt"))
    s.filter(Array[Predicate](inOf("dt", "20250102")))
    countRows(s) shouldBe 5 // only tri_b survives; tri_a and tri_c are skipped from their first row
  }

  test("a runtime In on the partition column skips a whole file (aborts after its first record)") {
    val path = hiddenFile()
    val s = scan(path, Some("dt"))
    s.filter(Array[Predicate](inOf("dt", "20250102")))
    // Whole-file skip: row 0 (dt=20250109) fails the runtime filter, so the file is aborted and the
    // hidden dt=20250102 record at row 1 is never read.
    countRows(s) shouldBe 0
  }

  test("per-row filtering (no partition_columns) reads the same file fully — proving the skip above") {
    val path = hiddenFile()
    val s = scan(path, None) // feature off ⇒ no short-circuit, every record evaluated
    s.filter(Array[Predicate](inOf("dt", "20250102")))
    countRows(s) shouldBe 1 // the hidden dt=20250102 record is found
  }

  test("a runtime filter on a NON-partition column does not short-circuit") {
    val path = hiddenFile()
    val s = scan(path, Some("dt")) // dt declared constant, but the runtime filter targets v
    s.filter(Array[Predicate](inOf("v", "01")))
    // v is not a partition column, so an early abort would be unsafe; the engine falls back to
    // per-row filtering and finds the row with v=01 (regardless of its dt).
    countRows(s) shouldBe 1
  }

  test("static + runtime predicates on the partition column AND-compose (intersection) and still skip") {
    val s = scan(threeFiles(), Some("dt"), pushed = Array[Predicate](inOf("dt", "20250101", "20250102")))
    s.filter(Array[Predicate](inOf("dt", "20250102", "20250103"))) // runtime side
    // AND of {0101,0102} and {0102,0103} = {0102}; both predicates are on the partition column,
    // so the short-circuit still applies and only tri_b is read.
    countRows(s) shouldBe 5
  }

  test("a runtime predicate on a non-partition column disables an otherwise-eligible short-circuit") {
    val path = hiddenFile()
    // Static predicate is on dt (eligible), but the runtime predicate references v (not a partition
    // column), so the batch must NOT short-circuit — otherwise it would abort row 0 (dt=20250109,
    // which fails the static dt filter) and wrongly drop the hidden matching record.
    val s = scan(path, Some("dt"), pushed = Array[Predicate](inOf("dt", "20250102")))
    s.filter(Array[Predicate](inOf("v", "01")))
    countRows(s) shouldBe 1 // hidden row dt=20250102, v=01 matches both, found via per-row filtering
  }

  test("filter(null) clears the runtime predicates") {
    val s = scan(threeFiles(), Some("dt"))
    s.filter(Array[Predicate](inOf("dt", "20250102")))
    s.filter(null) // Spark passes null to reset; the batch must read everything again
    countRows(s) shouldBe 15 // all three files, unfiltered
  }

  test("filterAttributes is empty when an aggregate is pushed (the scan emits partial rows)") {
    val aggSpec = FixateAggSpec(Array.empty, new StructType().add("cnt", LongType, nullable = false))
    val s = scan(threeFiles(), Some("dt"), agg = Some(aggSpec))
    s.filterAttributes() shouldBe empty
  }
}
