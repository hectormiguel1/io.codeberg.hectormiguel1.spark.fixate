package io.codeberg.hectormiguel.spark.fixate

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.connector.read._
import org.apache.spark.sql.connector.metric.CustomMetric
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.sql.sources
import org.apache.spark.util.LongAccumulator
import io.codeberg.hectormiguel.spark.fixate.metric._
import io.codeberg.hectormiguel.spark.fixate.compiler.FixateAggSpec

/**
 * Defines the logical scan for the pruned schema.
 *
 * @param originalSchema Full schema defined on the table.
 * @param prunedSchema Schema with pruned columns.
 * @param options Scan options.
 * @param limitValue Limit value pushed down.
 * @param pushedFilters Filters pushed down.
 * @param aggSpec Pushed aggregate spec; when present its partial schema is the read schema.
 */
class FixateScan(
    val originalSchema: StructType,
    val prunedSchema: StructType,
    val options: CaseInsensitiveStringMap,
    val limitValue: Int,
    val pushedFilters: Array[sources.Filter],
    val aggSpec: Option[FixateAggSpec] = None
) extends Scan with SupportsReportStatistics {

  // Driver-side accumulator summing each task's uncompressed (decompressed) bytes, read from
  // the native engine at task end. Unlike the DSv2 custom metric (which Spark does not surface
  // as a task accumulable), a named accumulator reliably appears in SparkListenerTaskEnd, so
  // benchmarks/tooling can read the total uncompressed footprint of the scan.
  private val uncompressedAcc: LongAccumulator =
    SparkSession.active.sparkContext.longAccumulator("fixate_uncompressed_bytes")

  /**
   * Returns the schema to be read: the partial-aggregate schema when an aggregate
   * was pushed, otherwise the pruned column schema.
   */
  override def readSchema(): StructType = aggSpec.map(_.partialSchema).getOrElse(prunedSchema)

  /**
   * Reports driver-side statistics (size + row count) so Catalyst can make broadcast-vs-sort-merge
   * and cost decisions. Without this, Spark assumes `defaultSizeInBytes` (Long.MaxValue) and never
   * broadcasts a Fixate side. For fixed-width files the row count is computed from `record_length`
   * and the uncompressed size (file size for plaintext, gzip ISIZE trailer for gzip) — no scan.
   * See Proposal 03 (Tier A). Statistics affect planning only, never row output.
   */
  override def estimateStatistics(): Statistics = {
    val conf = SparkSession.active.sparkContext.hadoopConfiguration
    FixateStatistics.estimate(readSchema(), originalSchema, options, aggSpec.isDefined, conf)
  }

  /**
   * Creates the batch representation.
   *
   * @return A Batch instance.
   */
  override def toBatch(): Batch = {
    new FixateBatch(originalSchema, prunedSchema, options, limitValue, pushedFilters, aggSpec, uncompressedAcc)
  }

  /**
   * Scan description shown in the physical plan, following the same `Key: value`
   * convention as Spark's built-in DataSource V2 scans (FileScan / JDBCScan):
   * only-present pushdowns are listed, then ReadSchema. Appears after Spark's
   * `BatchScan <table>[output]` prefix in the plan.
   *
   * @return A formatted description string.
   */
  override def description(): String = {
    val parts = scala.collection.mutable.ArrayBuffer.empty[String]
    if (pushedFilters.nonEmpty) {
      parts += s"PushedFilters: [${pushedFilters.mkString(", ")}]"
    }
    aggSpec.foreach { spec =>
      parts += s"PushedAggregation: [${spec.partialSchema.fieldNames.mkString(", ")}]"
    }
    if (limitValue > 0) {
      parts += s"PushedLimit: $limitValue"
    }
    parts += s"ReadSchema: ${readSchema().catalogString}"
    parts.mkString(", ")
  }

  /**
   * Defines supported custom task metrics.
   *
   * @return Array of CustomMetric objects.
   */
  override def supportedCustomMetrics(): Array[CustomMetric] = {
    Array(
      new RingBuffer1FullStallsCountMetric(),
      new RingBuffer1FullStallsTimeMetric(),
      new EmptyStallsCountMetric(),
      new EmptyStallsTimeMetric(),
      new UncompressedBytesReadMetric(),
      new SplitsCountMetric(),
      new SizeOfFilesMetric(),
      new FileIndexMetric()
    )
  }
}
