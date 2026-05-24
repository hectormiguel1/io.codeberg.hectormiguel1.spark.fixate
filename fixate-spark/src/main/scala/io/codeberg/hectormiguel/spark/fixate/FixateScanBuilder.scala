package io.codeberg.hectormiguel.spark.fixate

import org.apache.spark.sql.connector.read._
import org.apache.spark.sql.connector.expressions.aggregate.Aggregation
import org.apache.spark.sql.types._
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.sql.sources

import io.codeberg.hectormiguel.spark.fixate.compiler.{FixateAggregateCompiler, FixateAggSpec, FixateFilterCompiler}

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
   * FIX-002: a filter is reported as pushed if and only if it actually compiles to a
   * PushedFilter via the compiler's single source of truth (FixateFilterCompiler.compileOne).
   * Previously a separate isFilterSupported heuristic could mark a filter "pushed" that the
   * compiler then failed to build (e.g. a Date literal of an unexpected type, or an
   * unparseable Int/Long literal), so the filter was silently dropped from BOTH the pushed
   * set and Spark's post-scan set — returning wrong rows. Now every supported-but-uncompilable
   * filter is returned to Spark for post-scan evaluation.
   *
   * @param filters Input array of filters.
   * @return Filters Spark must still evaluate (everything that did not compile).
   */
  override def pushFilters(filters: Array[sources.Filter]): Array[sources.Filter] = {
    // Resolve positions against the full schema (same as the partition reader at init time)
    // so a filter on a pruned column still compiles identically.
    val positions = FixateFilterCompiler.fieldPositions(schema, options)
    val (pushed, postScan) = filters.partition { f =>
      FixateFilterCompiler.compileOne(f, schema, positions).isDefined
    }
    this.pushedFiltersArray = pushed
    postScan
  }

  /**
   * Returns currently pushed down filters.
   *
   * @return Array of pushed filters.
   */
  override def pushedFilters(): Array[sources.Filter] = pushedFiltersArray

  /**
   * Attempts to push a global aggregate (COUNT/SUM/MIN/MAX, no GROUP BY) to the
   * native engine. Returns false (leaving aggregation to Spark) when any part is
   * unsupported.
   *
   * @param aggregation The requested aggregation.
   * @return True if the entire aggregation was accepted.
   */
  override def pushAggregation(aggregation: Aggregation): Boolean = {
    // The native aggregate fast-path treats a malformed field as null (PERMISSIVE-like) and
    // never drops a record, so it cannot honor DROPMALFORMED's row-drop semantics (e.g. a
    // COUNT(*) would still count a record Spark would have dropped). Decline pushdown in that
    // mode so Spark does the full parse + drop + aggregate. FAILFAST and PERMISSIVE push
    // normally (their semantics match the accumulator path). See docs/known_issues.md TEST-012.
    val mode = options.getOrDefault("mode", "FAILFAST").toUpperCase
    if (mode == "DROPMALFORMED") { pushedAgg = None; return false }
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
