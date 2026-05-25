package io.codeberg.hectormiguel.spark.fixate

import java.util.OptionalLong

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FSDataInputStream, FileStatus}
import org.apache.spark.sql.connector.read.Statistics
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.slf4j.LoggerFactory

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

  private final case class Stats(size: OptionalLong, rows: OptionalLong) extends Statistics {
    override def sizeInBytes(): OptionalLong = size
    override def numRows(): OptionalLong = rows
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
    Stats(OptionalLong.of(sizeBytes), rowsOpt)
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
