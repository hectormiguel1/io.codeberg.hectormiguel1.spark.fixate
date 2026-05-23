package io.codeberg.hectormiguel.spark.fixate

import org.apache.spark.sql.connector.read._
import org.apache.spark.sql.connector.expressions.aggregate.Aggregation
import org.apache.spark.sql.types._
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.sql.sources

import io.codeberg.hectormiguel.spark.fixate.compiler.{FixateAggregateCompiler, FixateAggSpec}

/**
 * Scan builder that supports required column push-down, limit push-down, filter
 * push-down, and aggregate push-down (global COUNT/SUM/MIN/MAX, no GROUP BY).
 *
 * @param schema The full table schema.
 * @param options CaseInsensitiveStringMap containing scan options.
 */
class FixateScanBuilder(
    val schema: StructType,
    val options: CaseInsensitiveStringMap
) extends ScanBuilder
  with SupportsPushDownRequiredColumns
  with SupportsPushDownLimit
  with SupportsPushDownFilters
  with SupportsPushDownAggregates {

  private var prunedSchema: StructType = schema
  private var limitValue: Int = -1
  private var pushedFiltersArray: Array[sources.Filter] = Array.empty
  private var pushedAgg: Option[FixateAggSpec] = None

  /**
   * Captures the pruned schema requested by Spark's optimizer.
   *
   * @param requiredSchema Pruned columns schema.
   */
  override def pruneColumns(requiredSchema: StructType): Unit = {
    prunedSchema = requiredSchema
  }

  /**
   * Captures the limit value pushed down by Spark.
   *
   * @param limit Limit value.
   * @return False (Spark still checks the limit).
   */
  override def pushLimit(limit: Int): Boolean = {
    this.limitValue = limit
    false
  }

  /**
   * Pushes down filters to the scanner.
   *
   * @param filters Input array of filters.
   * @return Unsupported filters to be evaluated by Spark.
   */
  override def pushFilters(filters: Array[sources.Filter]): Array[sources.Filter] = {
    val (supported, unsupported) = filters.partition(isFilterSupported)
    this.pushedFiltersArray = supported
    unsupported
  }

  /**
   * Returns currently pushed down filters.
   *
   * @return Array of pushed filters.
   */
  override def pushedFilters(): Array[sources.Filter] = pushedFiltersArray

  private def isFilterSupported(filter: sources.Filter): Boolean = {
    filter match {
      case sources.EqualTo(attr, _) => isAttributeSupported(attr)
      case sources.LessThan(attr, _) => isAttributeSupported(attr)
      case sources.LessThanOrEqual(attr, _) => isAttributeSupported(attr)
      case sources.GreaterThan(attr, _) => isAttributeSupported(attr)
      case sources.GreaterThanOrEqual(attr, _) => isAttributeSupported(attr)
      case _ => false
    }
  }

  private def isAttributeSupported(attr: String): Boolean = {
    val fieldIdx = schema.fieldNames.indexOf(attr)
    if (fieldIdx < 0) return false
    val dataType = schema.fields(fieldIdx).dataType
    dataType == StringType || dataType == IntegerType || dataType == LongType
  }

  /**
   * Attempts to push a global aggregate (COUNT/SUM/MIN/MAX, no GROUP BY) to the
   * native engine. Returns false (leaving aggregation to Spark) when any part is
   * unsupported.
   *
   * @param aggregation The requested aggregation.
   * @return True if the entire aggregation was accepted.
   */
  override def pushAggregation(aggregation: Aggregation): Boolean = {
    // The native aggregate path accumulates over ALL data records and does not apply
    // pushed filters, so refuse aggregate push-down when any filter was pushed (Spark
    // then performs the aggregation itself over the filtered scan).
    if (pushedFiltersArray.nonEmpty) {
      pushedAgg = None
      return false
    }
    FixateAggregateCompiler.compile(aggregation, schema, options) match {
      case Some(spec) => pushedAgg = Some(spec); true
      case None       => pushedAgg = None; false
    }
  }

  /**
   * Each file is its own partition, so the engine emits PARTIAL aggregates that
   * Spark must merge across partitions; complete push-down is not claimed.
   */
  override def supportCompletePushDown(aggregation: Aggregation): Boolean = false

  /**
   * Builds the logical Scan.
   *
   * @return A Scan instance.
   */
  override def build(): Scan = {
    new FixateScan(schema, prunedSchema, options, limitValue, pushedFiltersArray, pushedAgg)
  }
}
