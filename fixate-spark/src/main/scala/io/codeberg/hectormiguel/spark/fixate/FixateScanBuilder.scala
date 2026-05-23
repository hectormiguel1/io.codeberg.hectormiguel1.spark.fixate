package io.codeberg.hectormiguel.spark.fixate

import org.apache.spark.sql.connector.read._
import org.apache.spark.sql.types._
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.sql.sources

/**
 * Scan builder that supports required column push-down, limit push-down, and filter push-down.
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
  with SupportsPushDownFilters {
  
  private var prunedSchema: StructType = schema
  private var limitValue: Int = -1
  private var pushedFiltersArray: Array[sources.Filter] = Array.empty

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
   * Builds the logical Scan.
   *
   * @return A Scan instance.
   */
  override def build(): Scan = {
    new FixateScan(schema, prunedSchema, options, limitValue, pushedFiltersArray)
  }
}
