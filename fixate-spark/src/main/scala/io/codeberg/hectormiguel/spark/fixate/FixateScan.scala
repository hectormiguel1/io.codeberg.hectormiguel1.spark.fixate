package io.codeberg.hectormiguel.spark.fixate

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.connector.read._
import org.apache.spark.sql.connector.expressions.{Expressions, NamedReference}
import org.apache.spark.sql.connector.expressions.filter.Predicate
import org.apache.spark.sql.connector.metric.CustomMetric
import org.apache.spark.sql.types._
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.util.LongAccumulator
import io.codeberg.hectormiguel.spark.fixate.metric._
import io.codeberg.hectormiguel.spark.fixate.compiler.{FixateAggSpec, FixateFilterCompiler, FixatePredicateCompiler}

import scala.collection.mutable.ArrayBuffer

/**
 * Defines the logical scan for the pruned schema.
 *
 * @param originalSchema Full schema defined on the table.
 * @param prunedSchema Schema with pruned columns.
 * @param options Scan options.
 * @param limitValue Limit value pushed down.
 * @param pushedPredicates V2 predicates pushed down (the static ones reported by the builder).
 * @param aggSpec Pushed aggregate spec; when present its partial schema is the read schema.
 * @param partitionShortCircuit Plan-time short-circuit decision from the static pushed predicates
 *        (used for the plan description); the batch uses the runtime-aware [[effectiveShortCircuit]].
 * @param partitionColumns Columns the user declared constant per file (Proposal 04). When every
 *        active predicate — static AND any runtime/DPP predicate — references only these, the
 *        engine can decide a whole file from its first record.
 */
class FixateScan(
    val originalSchema: StructType,
    val prunedSchema: StructType,
    val options: CaseInsensitiveStringMap,
    val limitValue: Int,
    val pushedPredicates: Array[Predicate],
    val aggSpec: Option[FixateAggSpec] = None,
    val sampleFraction: Double = 0.0,
    val sampleSeed: Long = 0L,
    val partitionShortCircuit: Boolean = false,
    val partitionColumns: Set[String] = Set.empty
) extends Scan with SupportsReportStatistics with SupportsRuntimeV2Filtering {

  // Runtime (dynamic) predicates supplied by Spark at execution time — e.g. the matching join
  // keys derived from the broadcast side of a star-schema join (SupportsRuntimeV2Filtering).
  // Spark calls filter() on this single Scan instance before toBatch(), so they are AND-combined
  // with the static predicates into the batch's native filter program: the per-partition engine
  // then prunes fact rows that cannot match, with no user-written filter.
  @volatile private var runtimePredicates: Array[Predicate] = Array.empty

  // Driver-side accumulator summing each task's uncompressed (decompressed) bytes, read from
  // the native engine at task end. A named accumulator reliably appears in SparkListenerTaskEnd,
  // so benchmarks/tooling can read the total uncompressed footprint of the scan.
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
   * Compiles the static + runtime predicates into the native filter program (leaf comparisons +
   * AND/OR/NOT node tree). Compiling the union here means static pushdown and runtime/DPP filters
   * compose conjunctively and uniformly — `FixatePredicateCompiler` ANDs all top-level predicates.
   */
  private def compiledProgram(): FixatePredicateCompiler.PredicateProgram = {
    val all = if (runtimePredicates.isEmpty) pushedPredicates else pushedPredicates ++ runtimePredicates
    if (all.isEmpty) FixatePredicateCompiler.PredicateProgram.empty
    else {
      val positions = FixateFilterCompiler.fieldPositions(originalSchema, options)
      FixatePredicateCompiler.compile(all, originalSchema, positions).program
    }
  }

  /**
   * Whether the partition short-circuit is safe for THIS batch, accounting for the runtime
   * predicates that arrived after planning. It is safe exactly when partition columns were declared
   * and every active predicate — the static pushed ones plus any runtime/DPP predicate — references
   * only those constant-per-file columns, so the first record decides the whole file. This is what
   * lets a runtime In filter (e.g. the broadcast join keys of a star-schema query) on a partition
   * column skip entire non-matching files, not just filter rows. When no partition columns were
   * declared it falls back to the plan-time decision (always false in that case).
   */
  private def effectiveShortCircuit(): Boolean = {
    if (partitionColumns.isEmpty) return partitionShortCircuit
    val all = pushedPredicates ++ runtimePredicates
    all.nonEmpty && all.forall(p => p.references().forall(r =>
      r.fieldNames().length == 1 && partitionColumns.contains(r.fieldNames()(0))))
  }

  /**
   * Creates the batch representation.
   */
  override def toBatch(): Batch = {
    new FixateBatch(originalSchema, prunedSchema, options, limitValue, compiledProgram(), aggSpec, uncompressedAcc, sampleFraction, sampleSeed, effectiveShortCircuit())
  }

  /**
   * Columns Spark may supply a runtime filter for (SupportsRuntimeV2Filtering). We advertise the
   * top-level columns whose type the native In filter supports (Int/Long/Short/Byte/String) — the
   * plausible join keys of a fixed-width fact table. (Timestamp is excluded for tz parity, see
   * ENH-004; Date/Boolean/float In are not yet supported by the native In comparator.) Declined
   * entirely when an aggregate is pushed (the scan then emits partial rows, not filterable data).
   */
  override def filterAttributes(): Array[NamedReference] = {
    if (aggSpec.isDefined) return Array.empty
    readSchema().fields.collect {
      case f if isRuntimeFilterable(f.dataType) => Expressions.column(f.name)
    }
  }

  /**
   * Receives runtime predicates (typically `In(joinKey, broadcastKeys)`) at execution time.
   * Stored here and AND-combined into the batch's program by toBatch(); each compiles through the
   * same predicate compiler as a static predicate (an uncompilable one is simply dropped — the
   * join itself is the correctness backstop, so a dropped runtime filter only forgoes pruning).
   */
  override def filter(predicates: Array[Predicate]): Unit = {
    runtimePredicates = if (predicates == null) Array.empty else predicates
  }

  private def isRuntimeFilterable(dt: DataType): Boolean = dt match {
    case IntegerType | LongType | ShortType | ByteType | StringType => true
    case _ => false
  }

  /**
   * Scan description shown in the physical plan: pushed predicates, aggregation, limit, then
   * ReadSchema — mirroring Spark's built-in DataSource V2 scans.
   */
  override def description(): String = {
    val parts = ArrayBuffer.empty[String]
    if (pushedPredicates.nonEmpty) {
      parts += s"PushedFilters: [${pushedPredicates.map(_.describe()).mkString(", ")}]"
    }
    aggSpec.foreach { spec =>
      parts += s"PushedAggregation: [${spec.partialSchema.fieldNames.mkString(", ")}]"
    }
    if (limitValue > 0) {
      parts += s"PushedLimit: $limitValue"
    }
    if (sampleFraction > 0.0) {
      parts += f"PushedSample: $sampleFraction%.4f"
    }
    if (partitionShortCircuit) {
      parts += "PartitionShortCircuit: true"
    }
    parts += s"ReadSchema: ${readSchema().catalogString}"
    parts.mkString(", ")
  }

  /**
   * Defines supported custom task metrics.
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
