package io.codeberg.hectormiguel.spark.fixate

import java.math.BigDecimal
import java.util.{Collections, Optional, OptionalLong, HashMap => JHashMap, Map => JMap}

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FSDataInputStream, FileStatus}
import org.apache.spark.sql.connector.expressions.{Expressions, NamedReference}
import org.apache.spark.sql.connector.read.Statistics
import org.apache.spark.sql.connector.read.colstats.ColumnStatistics
import org.apache.spark.sql.types._
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.slf4j.LoggerFactory

import scala.collection.mutable.LinkedHashMap

import io.codeberg.hectormiguel.spark.fixate.config.FixateReaderConfig

/**
 * Driver-side statistics for a Fixate scan (Proposal 03, Tier A).
 *
 * Computes `sizeInBytes` and (when fixed-width) an exact-ish `numRows` purely from file metadata
 * — no full scan. For fixed-width files `numRows = uncompressedBytes / record_length`; the
 * uncompressed size is the on-disk size (plaintext) or the gzip ISIZE trailer (read as the last
 * 4 bytes, no inflate). `sizeInBytes` is the uncompressed footprint, since the scan emits
 * decompressed rows and that is what join/broadcast planning should reason about.
 *
 * Statistics only influence planning, never row output, so every uncertain path falls back
 * conservatively (over-estimate size, omit numRows) rather than risking a bad plan.
 */
object FixateStatistics {
  private val logger = LoggerFactory.getLogger(getClass)

  /** Conservative uncompressed-size multiplier when it can't be read cheaply (raw zlib, or an
   *  implausible/wrapped gzip ISIZE). Over-estimating size only prevents an over-eager broadcast
   *  — it never causes one — so erring high is the safe direction. */
  private val FallbackCompressionRatio = 10.0

  /** UnsafeRow carries per-row overhead beyond raw field bytes; nudge sizeInBytes up slightly so
   *  broadcast decisions stay conservative. */
  private val RowOverheadFactor = 1.1

  /** Minimum bytes for a gzip member (10-byte header + 8-byte trailer). */
  private val MinGzipSize = 18L

  private final case class Stats(
      size: OptionalLong, rows: OptionalLong,
      cols: JMap[NamedReference, ColumnStatistics] = Collections.emptyMap()
  ) extends Statistics {
    override def sizeInBytes(): OptionalLong = size
    override def numRows(): OptionalLong = rows
    override def columnStats(): JMap[NamedReference, ColumnStatistics] = cols
  }

  private final case class ColStats(
      nc: OptionalLong, dc: OptionalLong, mn: Optional[Object], mx: Optional[Object]
  ) extends ColumnStatistics {
    override def nullCount(): OptionalLong = nc
    // distinctCount (ndv) is what Catalyst's FilterEstimation needs to estimate equality/range
    // selectivity — without it the optimizer falls back to a flat default and the min/max are unused.
    override def distinctCount(): OptionalLong = dc
    override def min(): Optional[Object] = mn
    override def max(): Optional[Object] = mx
  }

  /**
   * Estimates statistics for a scan.
   *
   * @param readSchema     The scan's read schema (partial-aggregate schema when aggregated).
   * @param originalSchema The full table schema (drives option/layout parsing).
   * @param options        Scan options.
   * @param aggregated     True when an aggregate is pushed (scan emits one partial row per file).
   * @param conf           Hadoop configuration for file I/O.
   */
  def estimate(
      readSchema: StructType,
      originalSchema: StructType,
      options: CaseInsensitiveStringMap,
      aggregated: Boolean,
      conf: Configuration
  ): Statistics = {
    val statuses =
      try FixateFileLister.listFiles(options.get("path"), conf)
      catch {
        case e: Exception =>
          logger.warn("Fixate statistics: file listing failed; reporting no stats", e)
          return Stats(OptionalLong.empty(), OptionalLong.empty())
      }

    val cfg = FixateReaderConfig.parse(options, originalSchema)

    // Aggregate pushdown emits exactly one partial-aggregate row per file/partition, so the
    // post-scan relation is tiny — report file-count rows, not the data-row estimate, or Catalyst
    // would massively over-size the aggregate.
    if (aggregated) {
      val nFiles = statuses.length.toLong
      val perRow = math.max(64L, estimateRowSize(readSchema))
      return Stats(OptionalLong.of(math.max(1L, nFiles * perRow)), OptionalLong.of(nFiles))
    }

    val recordLength = cfg.recordLength // 0 == delimited / line-framed
    val skipRowsPerFile = cfg.skipHeaderLines.toLong + cfg.skipTrailerLines.toLong

    var totalUncompressed = 0L
    var totalRows = 0L
    var allRowsKnown = recordLength > 0 // numRows is only meaningful in fixed-width mode

    for (st <- statuses) {
      val (uncompressed, known) = uncompressedSizeOf(st, cfg.compressed, conf)
      totalUncompressed += uncompressed
      if (recordLength > 0) {
        val dataBytes = math.max(0L, uncompressed - skipRowsPerFile * recordLength)
        totalRows += dataBytes / recordLength
        if (!known) allRowsKnown = false // a ratio-guessed size makes the row count untrustworthy
      }
    }

    val sizeBytes = math.max(1L, (totalUncompressed * RowOverheadFactor).toLong)
    // Report numRows only when fixed-width AND every file's uncompressed size was actually known
    // (plaintext exact, or a trustworthy gzip ISIZE). For delimited input, or when any file fell
    // back to the ratio guess, omit numRows rather than publish a fabricated count.
    val rowsOpt = if (allRowsKnown) OptionalLong.of(totalRows) else OptionalLong.empty()

    // Tier B (opt-in): merge per-file sidecar column stats into ColumnStatistics. Off / any
    // missing-or-stale sidecar ⇒ no column stats (Tier A size+rows still stand).
    val colStats =
      if (options.getOrDefault("statistics_sidecar", "false").trim.toBoolean)
        buildColumnStats(readSchema, originalSchema, statuses, conf)
      else Collections.emptyMap[NamedReference, ColumnStatistics]()
    Stats(OptionalLong.of(sizeBytes), rowsOpt, colStats)
  }

  /**
   * Loads every file's sidecar, validates it, and merges per-column stats (counts summed, global
   * min/max by the column's ordering) into a NamedReference→ColumnStatistics map for the columns
   * in `readSchema`. Returns empty if the option is off or ANY file lacks a valid sidecar (partial
   * coverage would mislead the optimizer).
   */
  private def buildColumnStats(
      readSchema: StructType, originalSchema: StructType, statuses: Array[FileStatus], conf: Configuration
  ): JMap[NamedReference, ColumnStatistics] = {
    val loaded = statuses.map(st => FixateStatsSidecar.load(conf, st, originalSchema))
    if (loaded.isEmpty || loaded.exists(_.isEmpty)) return Collections.emptyMap()

    // Accumulate per column name across files: (count, nullCount, ndv, min, max).
    val acc = LinkedHashMap[String, (Long, Long, Long, Option[String], Option[String])]()
    for (fs <- loaded.flatten; c <- fs.cols) {
      val (cnt, nc, ndv, mn, mx) = acc.getOrElse(c.name, (0L, 0L, 0L, None, None))
      val typ = readSchema.fields.find(_.name == c.name).map(_.dataType).getOrElse(StringType)
      acc.put(c.name, (cnt + c.count, nc + c.nullCount, ndv + c.ndv,
        mergeMin(typ, mn, c.min), mergeMax(typ, mx, c.max)))
    }

    val out = new JHashMap[NamedReference, ColumnStatistics]()
    for (f <- readSchema.fields; (cnt, nc, ndv, mn, mx) <- acc.get(f.name)) {
      // Per-file HLL sketches can't be unioned from their scalar results, so sum the per-file ndvs
      // (assumes disjoint values across files) and cap at the non-null count — a slight over-estimate
      // that only sharpens equality selectivity (≈1/ndv) conservatively, never inflates row counts.
      val mergedNdv = if (cnt > 0L) math.min(ndv, cnt) else ndv
      out.put(Expressions.column(f.name),
        ColStats(OptionalLong.of(nc), OptionalLong.of(mergedNdv),
          boxValue(f.dataType, mn), boxValue(f.dataType, mx)))
    }
    out
  }

  private def mergeMin(dt: DataType, a: Option[String], b: Option[String]): Option[String] = (a, b) match {
    case (None, x) => x
    case (x, None) => x
    case (Some(x), Some(y)) => if (lessThan(dt, y, x)) Some(y) else Some(x)
  }

  private def mergeMax(dt: DataType, a: Option[String], b: Option[String]): Option[String] = (a, b) match {
    case (None, x) => x
    case (x, None) => x
    case (Some(x), Some(y)) => if (lessThan(dt, x, y)) Some(y) else Some(x)
  }

  /** Orders two textual values by the column type: numerically for numeric types, lexicographically
   *  otherwise (correct for fixed-width strings and ISO yyyy-MM-dd dates). */
  private def lessThan(dt: DataType, a: String, b: String): Boolean = dt match {
    case IntegerType | LongType | ShortType | ByteType | DoubleType | FloatType | _: DecimalType =>
      try new BigDecimal(a.trim).compareTo(new BigDecimal(b.trim)) < 0
      catch { case _: Exception => a < b }
    case _ => a < b
  }

  /** Boxes a textual min/max into the column type's value for ColumnStatistics (omitted on any
   *  parse failure or unsupported type). Note: Spark only consumes column min/max under CBO. */
  private def boxValue(dt: DataType, s: Option[String]): Optional[Object] = s match {
    case None => Optional.empty()
    case Some(v) =>
      try {
        val boxed: Object = dt match {
          case IntegerType    => Int.box(v.trim.toInt)
          case LongType       => Long.box(v.trim.toLong)
          case ShortType      => Short.box(v.trim.toShort)
          case ByteType       => Byte.box(v.trim.toByte)
          case DoubleType     => Double.box(v.trim.toDouble)
          case FloatType      => Float.box(v.trim.toFloat)
          case _: DecimalType => new BigDecimal(v.trim)
          case StringType     => v
          case _              => return Optional.empty()
        }
        Optional.of(boxed)
      } catch { case _: Exception => Optional.empty() }
  }

  /**
   * Returns the uncompressed byte size of one file and whether that size is "known" (exact for
   * plaintext, trustworthy gzip ISIZE) vs a conservative ratio guess (raw zlib / wrapped ISIZE).
   */
  private def uncompressedSizeOf(
      st: FileStatus,
      compressed: Boolean,
      conf: Configuration
  ): (Long, Boolean) = {
    val len = st.getLen
    if (!compressed) return (len, true) // plaintext: on-disk size IS the uncompressed size
    if (len < MinGzipSize) return ((len * FallbackCompressionRatio).toLong, false)

    var in: FSDataInputStream = null
    try {
      val fs = st.getPath.getFileSystem(conf)
      in = fs.open(st.getPath)
      val magic = new Array[Byte](2)
      readFully(in, magic, 2)
      val isGzip = (magic(0) & 0xff) == 0x1f && (magic(1) & 0xff) == 0x8b
      if (!isGzip) {
        // Raw zlib / headerless deflate has no ISIZE trailer — fall back to a ratio estimate.
        return ((len * FallbackCompressionRatio).toLong, false)
      }
      // gzip ISIZE: original size mod 2^32, little-endian, in the last 4 bytes (RFC 1952).
      val trailer = new Array[Byte](4)
      in.seek(len - 4)
      readFully(in, trailer, 4)
      val isize = (trailer(0) & 0xffL) | ((trailer(1) & 0xffL) << 8) |
        ((trailer(2) & 0xffL) << 16) | ((trailer(3) & 0xffL) << 24)
      // Plausibility: real data never expands, so uncompressed >= compressed. A smaller ISIZE
      // means it wrapped (uncompressed > 4 GiB) — don't trust it. (Concatenated multi-member
      // gzip can still under-count via the single trailer; that only mis-plans, never mis-reads.)
      if (isize >= len) (isize, true) else ((len * FallbackCompressionRatio).toLong, false)
    } catch {
      case e: Exception =>
        logger.warn(s"Fixate statistics: could not read gzip ISIZE for ${st.getPath}; using ratio estimate", e)
        ((len * FallbackCompressionRatio).toLong, false)
    } finally {
      if (in != null) try in.close() catch { case _: Exception => }
    }
  }

  private def readFully(in: FSDataInputStream, buf: Array[Byte], n: Int): Unit = {
    var off = 0
    while (off < n) {
      val r = in.read(buf, off, n - off)
      if (r < 0) throw new java.io.EOFException(s"expected $n bytes, got $off")
      off += r
    }
  }

  /** Rough per-row byte estimate for the aggregate-pushdown size (8 fixed + 8 slack per field). */
  private def estimateRowSize(schema: StructType): Long = schema.fields.length.toLong * 16 + 8
}
