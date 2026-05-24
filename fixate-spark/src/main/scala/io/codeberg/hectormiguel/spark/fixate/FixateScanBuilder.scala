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

  // Must stay in lock-step with FixateFilterCompiler.buildPushedFilter: a filter reported
  // as pushed here that the compiler cannot build would be silently dropped by Spark.
  private def isFilterSupported(filter: sources.Filter): Boolean = {
    filter match {
      case sources.EqualTo(attr, _)            => dataTypeOf(attr).exists(supportsEquality)
      case sources.LessThan(attr, _)           => dataTypeOf(attr).exists(supportsOrdering)
      case sources.LessThanOrEqual(attr, _)    => dataTypeOf(attr).exists(supportsOrdering)
      case sources.GreaterThan(attr, _)        => dataTypeOf(attr).exists(supportsOrdering)
      case sources.GreaterThanOrEqual(attr, _) => dataTypeOf(attr).exists(supportsOrdering)
      case _ => false
    }
  }

  private def dataTypeOf(attr: String): Option[DataType] = {
    val fieldIdx = schema.fieldNames.indexOf(attr)
    if (fieldIdx < 0) None else Some(schema.fields(fieldIdx).dataType)
  }

  /** Types comparable for equality pushdown (Boolean supports equality only). */
  private def supportsEquality(dt: DataType): Boolean = dt match {
    case StringType | IntegerType | LongType | ShortType | ByteType | DateType | BooleanType => true
    case _ => false
  }

  /** Types comparable for ordering pushdown (Boolean excluded). */
  private def supportsOrdering(dt: DataType): Boolean = dt match {
    case StringType | IntegerType | LongType | ShortType | ByteType | DateType => true
    case _ => false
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
    // The native aggregate path applies pushed filters before accumulating, so a
    // pushed filter and a pushed aggregate compose correctly (filtered rows only).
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
