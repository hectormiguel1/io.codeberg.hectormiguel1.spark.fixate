package io.codeberg.hectormiguel.spark.fixate

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.types._

/**
 * Proposal 03 Tier B — LEVERAGING the per-column sidecar statistics through Catalyst's
 * cost-based optimizer. [[StatsSidecarSpec]] verifies the stats are produced and surfaced as
 * `ColumnStatistics`; this spec verifies the optimizer actually CONSUMES them: distinctCount
 * (ndv), min, max and nullCount reach Catalyst's per-attribute statistics, sharpen a residual
 * filter's row-count estimate, and bound a join's output cardinality. The decisive contrast is
 * sidecar-on vs sidecar-off: only with column stats does the estimate move off the flat default.
 */
class ColumnStatsCboSpec extends FixateTestBase {

  private val RECLEN = 10
  private val N = 1000
  private val G = 100 // grp = id % G, so grp has G distinct values

  // id(5 Int, 0..N-1, all distinct) + grp(5 Int, id % G). 10-byte fixed-width records.
  private def schema: StructType = new StructType()
    .add("id", IntegerType, nullable = false,
      new MetadataBuilder().putLong("offset", 0).putLong("length", 5).build())
    .add("grp", IntegerType, nullable = false,
      new MetadataBuilder().putLong("offset", 5).putLong("length", 5).build())

  private def records(n: Int): String = (0 until n).map(i => f"$i%05d" + f"${i % G}%05d").mkString
  private val readOpts = Map("record_length" -> RECLEN.toString, "compression" -> "none")

  /** Writes the data file + its sidecar once and returns the path. */
  private def dataWithSidecar(name: String): String = {
    val path = writeTextFile(name, records(N))
    FixateStatsSidecar.generate(spark, path, schema, readOpts)
    path
  }

  private def read(path: String, sidecar: Boolean): DataFrame = {
    var r = spark.read.format(FORMAT).option("compression", "none").option("record_length", RECLEN.toString)
    if (sidecar) r = r.option("statistics_sidecar", "true")
    r.schema(schema).load(path)
  }

  /** CBO + plan stats must be on for the optimizer to read attribute stats and propagate them. */
  private def enableCbo(): Unit = {
    spark.conf.set("spark.sql.cbo.enabled", "true")
    spark.conf.set("spark.sql.cbo.planStats.enabled", "true")
    spark.conf.set("spark.sql.cbo.joinReorder.enabled", "true")
  }

  test("per-column ndv / min / max / nullCount reach Catalyst attribute statistics") {
    enableCbo()
    val df = read(dataWithSidecar("cbo_attrs.dat"), sidecar = true)
    val attrStats = df.queryExecution.optimizedPlan.stats.attributeStats
    val byName = attrStats.map { case (a, s) => a.name -> s }

    val id = byName("id")
    id.distinctCount.isDefined shouldBe true
    id.distinctCount.get.toLong should be > (N * 0.9).toLong // HLL++ approx of N distinct ids
    id.min.map(_.toString) shouldBe Some("0")
    id.max.map(_.toString) shouldBe Some((N - 1).toString)
    id.nullCount shouldBe Some(BigInt(0))

    // grp has only G distinct values — the ndv must reflect that, not the row count.
    val grp = byName("grp")
    grp.distinctCount.get.toLong should be <= (G + 5).toLong
  }

  test("CBO uses column stats to sharpen a residual filter's row-count estimate") {
    enableCbo()
    val path = dataWithSidecar("cbo_filter.dat")
    // `id > grp` is a two-column comparison, so the connector leaves it as a Catalyst Filter
    // (column-vs-literal is what pushes down) — exactly where FilterEstimation runs. With column
    // stats it estimates a selectivity below 1.0; without them it cannot and leaves the count flat.
    val pred = col("id") > col("grp")
    val withStats = read(path, sidecar = true).filter(pred).queryExecution.optimizedPlan.stats.rowCount
    val noStats = read(path, sidecar = false).filter(pred).queryExecution.optimizedPlan.stats.rowCount

    withStats.isDefined shouldBe true
    withStats.get should be < BigInt(N)   // stats shrank the estimate
    withStats.get should be > BigInt(0)
    noStats shouldBe Some(BigInt(N))      // no column stats ⇒ flat default, no shrink
  }

  test("CBO uses ndv to bound a join's output cardinality (far below the cartesian product)") {
    enableCbo()
    val df = read(dataWithSidecar("cbo_join.dat"), sidecar = true)
    // Self-join on grp (G distinct values): CBO estimates ≈ N*N / ndv(grp) ≈ N*N/G, NOT the N*N
    // cartesian product. Without ndv the optimizer would fall back to a far larger estimate.
    val joined = df.as("a").join(df.as("b"), col("a.grp") === col("b.grp"))
    val rows = joined.queryExecution.optimizedPlan.stats.rowCount
    rows.isDefined shouldBe true
    rows.get should be < BigInt(N) * BigInt(N)        // ndv kept it below the cartesian product
    rows.get should be > BigInt(N)                    // and above a trivial under-estimate
  }
}
