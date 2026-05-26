package io.codeberg.hectormiguel.spark.fixate

import org.apache.spark.sql.connector.read._
import org.apache.spark.sql.connector.expressions.aggregate.Aggregation
import org.apache.spark.sql.connector.expressions.filter.Predicate
import org.apache.spark.sql.types._
import org.apache.spark.sql.util.CaseInsensitiveStringMap

import io.codeberg.hectormiguel.spark.fixate.compiler.{FixateAggregateCompiler, FixateAggSpec, FixateFilterCompiler, FixatePredicateCompiler}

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
  with SupportsPushDownV2Filters
  with SupportsPushDownAggregates
  with SupportsPushDownTableSample {

  private var prunedSchema: StructType = schema
  private var limitValue: Int = -1
  private var pushedPredicatesArray: Array[Predicate] = Array.empty
  private var pushedAgg: Option[FixateAggSpec] = None
  private var sampleFraction: Double = 0.0 // 0 = no sample pushed
  private var sampleSeed: Long = 0L
  private var partitionShortCircuit: Boolean = false

  // Opt-in (Proposal 04): columns the user declares CONSTANT per file (e.g. a date the files are
  // partitioned by). When every pushed predicate references only these columns, the engine can
  // decide a whole file from its first record. Empty ⇒ feature off.
  private val partitionColumns: Set[String] =
    Option(options.get("partition_columns")).orElse(Option(options.get("partitioncolumns")))
      .map(_.split(",").iterator.map(_.trim).filter(_.nonEmpty).toSet)
      .getOrElse(Set.empty)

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
   * Normally returns false so Spark keeps its own GlobalLimit/CollectLimit as a backstop:
   * the native engine bounds DATA rows precisely, so Spark's check is a no-op and there is
   * no semantic risk.
   *
   * D1 EXCEPTION: when header/trailer routing is configured, the engine emits up to `limit`
   * DATA rows PLUS the header/trailer rows that are flushed at EOF (these are NOT data rows
   * and must survive a data-row limit, matching a no-limit read). That total exceeds `limit`,
   * so a retained Spark limit would truncate and drop the trailer. In that case we report the
   * limit as fully pushed (true) so Spark removes its own limit operator and returns every row
   * the engine emits — the limited data rows and the EOF-flushed trailer/header rows.
   *
   * @param limit Limit value.
   * @return True when header/trailer routing is active (engine owns the limit), else false.
   */
  override def pushLimit(limit: Int): Boolean = {
    this.limitValue = limit
    hasHeaderTrailerRouting
  }

  /**
   * Mirrors the native engine's `has_trailer_routing` predicate: a record-type indicator
   * column, a header/trailer struct column, or skip_header/trailer_lines all cause the engine
   * to emit header/trailer rows that are independent of the data-row limit. Detected from the
   * same option keys and schema column names the reader config uses.
   */
  private def hasHeaderTrailerRouting: Boolean = {
    def opt(keys: String*): Option[String] =
      keys.iterator.map(options.get).find(_ != null)
    def intOpt(default: Int, keys: String*): Int =
      opt(keys: _*).flatMap(s => scala.util.Try(s.trim.toInt).toOption).getOrElse(default)

    val skipHeaderLines = intOpt(0, "skip_header_lines", "skipheaderlines")
    val skipTrailerLines = intOpt(0, "skip_trailer_lines", "skiptrailerlines")
    val recordTypeColName =
      opt("record_type_column", "recordtypecolumn").getOrElse("record_type")
    val recordTypeColIdx = schema.fieldNames.indexOf(recordTypeColName)
    val headerFieldIdx = schema.fieldNames.indexOf("header")
    val trailerFieldIdx = schema.fieldNames.indexOf("trailer")

    recordTypeColIdx >= 0 || trailerFieldIdx >= 0 || headerFieldIdx >= 0 ||
      skipHeaderLines > 0 || skipTrailerLines > 0
  }

  /**
   * Pushes down V2 predicates (Proposal 00). Each top-level Predicate is compiled — including
   * AND/OR/NOT trees and IN/IS NULL/STARTS_WITH leaves — to the native filter program, all-or-
   * nothing. A predicate is reported as pushed iff its entire tree compiles (generalizing the
   * FIX-002 contract); anything that does not is returned for Spark to evaluate post-scan, so a
   * partially-supported predicate never silently drops rows. OR composition — which the legacy
   * V1 list API could not express — now pushes natively as one pass.
   *
   * @param predicates Input array of V2 predicates.
   * @return Predicates Spark must still evaluate (everything that did not fully compile).
   */
  override def pushPredicates(predicates: Array[Predicate]): Array[Predicate] = {
    // Resolve positions against the full schema (same as the reader at init) so a predicate on a
    // pruned column still compiles identically.
    val positions = FixateFilterCompiler.fieldPositions(schema, options)
    val result = FixatePredicateCompiler.compile(predicates, schema, positions)
    this.pushedPredicatesArray = result.pushed
    // Partition short-circuit (Proposal 04) is safe only when EVERY pushed predicate references
    // columns exclusively within the declared (constant-per-file) partition set — then the first
    // record's value decides the whole file. A non-partition predicate could fail row 1 yet pass
    // a later row, so it must not trigger an early abort.
    this.partitionShortCircuit = partitionColumns.nonEmpty && result.pushed.nonEmpty &&
      result.pushed.forall(p => p.references().forall(r =>
        r.fieldNames().length == 1 && partitionColumns.contains(r.fieldNames()(0))))
    result.residual
  }

  /**
   * Returns the predicates pushed to the native engine.
   */
  override def pushedPredicates(): Array[Predicate] = pushedPredicatesArray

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
   * Pushes a TABLESAMPLE (Proposal 01) into the native engine as an approximate, deterministic,
   * seed-respecting Bernoulli sample that SKIPS the field parse for discarded rows. Returning
   * true makes Spark DELETE its Sample operator, so we only accept cases our sampler reproduces
   * faithfully: a `[0, fraction)` window (lowerBound == 0), without replacement, fraction in
   * (0,1). Declined (false, Spark keeps its Sample) for withReplacement, a non-zero lowerBound,
   * an out-of-range fraction, a pushed aggregate (the scan emits partial rows, not data rows),
   * or header/trailer routing (those rows are emitted regardless of the data-row sample).
   */
  override def pushTableSample(
      lowerBound: Double, upperBound: Double, withReplacement: Boolean, seed: Long
  ): Boolean = {
    val fraction = upperBound - lowerBound
    // Sampling is applied before aggregation/field-parse in the engine, so it composes with a
    // pushed aggregate (df.sample(f).count() counts the sampled rows). Header/trailer routing is
    // declined: those rows are emitted at EOF independent of the data-row sample.
    val ok = !withReplacement && lowerBound == 0.0 && fraction > 0.0 && fraction < 1.0 &&
      !hasHeaderTrailerRouting
    if (ok) { sampleFraction = fraction; sampleSeed = seed }
    ok
  }

  /**
   * Builds the logical Scan.
   *
   * @return A Scan instance.
   */
  override def build(): Scan = {
    new FixateScan(schema, prunedSchema, options, limitValue, pushedPredicatesArray, pushedAgg, sampleFraction, sampleSeed, partitionShortCircuit, partitionColumns)
  }
}
