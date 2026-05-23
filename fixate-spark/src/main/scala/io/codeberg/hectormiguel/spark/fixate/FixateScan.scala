package io.codeberg.hectormiguel.spark.fixate

import org.apache.spark.sql.connector.read._
import org.apache.spark.sql.connector.metric.CustomMetric
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.sql.sources
import io.codeberg.hectormiguel.spark.fixate.metric._

/**
 * Defines the logical scan for the pruned schema.
 *
 * @param originalSchema Full schema defined on the table.
 * @param prunedSchema Schema with pruned columns.
 * @param options Scan options.
 * @param limitValue Limit value pushed down.
 * @param pushedFilters Filters pushed down.
 */
class FixateScan(
    val originalSchema: StructType,
    val prunedSchema: StructType, 
    val options: CaseInsensitiveStringMap,
    val limitValue: Int,
    val pushedFilters: Array[sources.Filter]
) extends Scan {
  
  /**
   * Returns the schema to be read.
   *
   * @return Pruned StructType.
   */
  override def readSchema(): StructType = prunedSchema
  
  /**
   * Creates the batch representation.
   *
   * @return A Batch instance.
   */
  override def toBatch(): Batch = {
    new FixateBatch(originalSchema, prunedSchema, options, limitValue, pushedFilters)
  }

  /**
   * Returns a description of the Scan, displaying pushed-down filters and limits.
   *
   * @return A formatted description string.
   */
  override def description(): String = {
    val filtersStr = if (pushedFilters.nonEmpty) pushedFilters.mkString("[", ", ", "]") else "[]"
    val limitStr = if (limitValue > 0) limitValue.toString else "none"
    s"FixateScan(filters=$filtersStr, limit=$limitStr)"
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
      new RingBuffer2FullStallsCountMetric(),
      new RingBuffer2FullStallsTimeMetric(),
      new RingBuffer2EmptyStallsCountMetric(),
      new RingBuffer2EmptyStallsTimeMetric(),
      new SplitsCountMetric(),
      new SizeOfFilesMetric(),
      new FileIndexMetric()
    )
  }
}
