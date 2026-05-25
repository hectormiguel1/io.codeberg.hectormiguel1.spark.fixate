package io.codeberg.hectormiguel.spark.fixate.metric

import java.lang.foreign.{MemorySegment, ValueLayout}
import java.nio.charset.StandardCharsets
import org.apache.spark.sql.types.StructType
import org.slf4j.LoggerFactory
import io.codeberg.hectormiguel.spark.fixate.jni.NativeLibLoader

/**
 * Handles collecting telemetry counters and column parse cycles from the native engine,
 * and formats them into a diagnostic report.
 *
 * @param filePath Path of the file being read.
 * @param engineHandle Native engine handle.
 * @param metricsSegment Memory segment containing standard counters.
 * @param colCyclesSegment Memory segment containing column profiling counters.
 * @param schema Pruned table schema.
 * @param fieldCount Number of fields in pruned schema.
 * @param rb1Addr Memory segment pointing to Ring Buffer 1.
 */
class FixateTelemetryLogger(
    val filePath: String,
    val engineHandle: MemorySegment,
    val metricsSegment: MemorySegment,
    val colCyclesSegment: MemorySegment,
    val schema: StructType,
    val fieldCount: Int,
    val rb1Addr: MemorySegment
) {
  private val logger = LoggerFactory.getLogger(classOf[FixateTelemetryLogger])

  var finalRb1FullStalls = 0L
  var finalRb1FullStallTimeNs = 0L
  var finalEmptyStalls = 0L
  var finalEmptyStallTimeNs = 0L
  var finalUncompressedBytes = 0L

  /**
   * Reads the native engine's resolved runtime optimization capabilities (via
   * fixate_get_capabilities) and logs them at INFO so clients can see the optimization level
   * actually in effect for this host: CPU arch, the SIMD tier backing the delimiter scan, the
   * build profile, the compression path, and the CPU feature bits. Best-effort and lock-free
   * (the native struct is populated once at init and never mutated).
   *
   * @param capsSegment A caller-allocated segment sized to Layouts.EngineCapabilitiesLayout.
   */
  def logCapabilities(capsSegment: MemorySegment): Unit = {
    if (engineHandle == null || engineHandle.address() == 0) return
    try {
      NativeLibLoader.fixate_get_capabilities.invoke(engineHandle, capsSegment)
      val abi = capsSegment.get(ValueLayout.JAVA_INT, 0)
      val compressed = capsSegment.get(ValueLayout.JAVA_BYTE, 6) != 0
      val optimized = capsSegment.get(ValueLayout.JAVA_BYTE, 7) != 0
      val cpuFeatures = capsSegment.get(ValueLayout.JAVA_LONG, 8)
      val simdName = readCStr(capsSegment, 16, 16)
      val archName = readCStr(capsSegment, 32, 16)
      logger.info(
        s"[Fixate] native engine ready for $filePath — arch=$archName, simd=$simdName, " +
          s"build=${if (optimized) "optimized" else "debug"}, " +
          s"input=${if (compressed) "compressed(zlib-ng)" else "plaintext"}, " +
          f"cpuFeatures=0x$cpuFeatures%x (caps abi=$abi)")
    } catch {
      case _: Throwable =>
    }
  }

  private def readCStr(seg: MemorySegment, offset: Long, max: Int): String = {
    val bytes = new Array[Byte](max)
    MemorySegment.copy(seg, ValueLayout.JAVA_BYTE, offset, bytes, 0, max)
    val nul = bytes.indexOf(0.toByte)
    val end = if (nul < 0) max else nul
    new String(bytes, 0, end, StandardCharsets.UTF_8)
  }

  /**
   * Reads standard diagnostic counters from the native engine.
   *
   * @return A tuple containing RB1 full count, RB1 full time, parser input-wait (empty)
   *         count, parser input-wait (empty) time, and total uncompressed bytes read.
   */
  def getTelemetryCounters: (Long, Long, Long, Long, Long) = {
    if (engineHandle != null && engineHandle.address() != 0) {
      try {
        NativeLibLoader.fixate_get_metrics.invoke(engineHandle, metricsSegment)
        (
          metricsSegment.get(ValueLayout.JAVA_LONG, 0),
          metricsSegment.get(ValueLayout.JAVA_LONG, 8),
          metricsSegment.get(ValueLayout.JAVA_LONG, 16),
          metricsSegment.get(ValueLayout.JAVA_LONG, 24),
          metricsSegment.get(ValueLayout.JAVA_LONG, 32)
        )
      } catch {
        case _: Throwable => (0L, 0L, 0L, 0L, 0L)
      }
    } else {
      (
        finalRb1FullStalls,
        finalRb1FullStallTimeNs,
        finalEmptyStalls,
        finalEmptyStallTimeNs,
        finalUncompressedBytes
      )
    }
  }

  /**
   * Logs a formatted telemetry report to Spark's logger.
   *
   * @param recordsEmitted Total records successfully returned to Spark.
   */
  def logTelemetry(recordsEmitted: Long): Unit = {
    if (engineHandle != null && engineHandle.address() != 0) {
      val counters = getTelemetryCounters
      finalRb1FullStalls = counters._1
      finalRb1FullStallTimeNs = counters._2
      finalEmptyStalls = counters._3
      finalEmptyStallTimeNs = counters._4
      finalUncompressedBytes = counters._5

      // Verbose per-file telemetry is diagnostic only; emit at DEBUG and skip building
      // the report (and the fixate_get_column_cycles downcall) unless DEBUG is enabled.
      if (logger.isDebugEnabled) {
        logger.debug(buildTelemetryString(recordsEmitted).toString())
      }
    }
  }

  private def buildTelemetryString(recordsEmitted: Long): StringBuilder = {
    val rb1StallMs = finalRb1FullStallTimeNs / 1000000.0
    val emptyMs = finalEmptyStallTimeNs / 1000000.0

    val rb1AvgStallMs = if (finalRb1FullStalls > 0) rb1StallMs / finalRb1FullStalls else 0.0
    val emptyAvgMs = if (finalEmptyStalls > 0) emptyMs / finalEmptyStalls else 0.0

    val totalCompressedBytes = rb1Addr.get(ValueLayout.JAVA_LONG, 8)
    val sb = new StringBuilder()
    sb.append(f"[Fixate Telemetry] Path: $filePath\n")
    sb.append(f"  -> Total compressed bytes read               : $totalCompressedBytes\n")
    sb.append(f"  -> Total uncompressed bytes read             : $finalUncompressedBytes\n")
    sb.append(f"  -> Total records parsed and emitted           : $recordsEmitted\n")
    sb.append(f"  -> Thread 1 (Scala Reader) RB1 Full Stalls   : $finalRb1FullStalls stalls, total stalled time = $rb1StallMs%.3f ms, avg stall time = $rb1AvgStallMs%.3f ms\n")
    sb.append(f"  -> Parser Input-Wait Stalls                  : $finalEmptyStalls stalls, total stalled time = $emptyMs%.3f ms, avg stall time = $emptyAvgMs%.3f ms")
    
    appendColumnCycles(sb, recordsEmitted)
    sb
  }

  private def appendColumnCycles(sb: StringBuilder, recordsEmitted: Long): Unit = {
    if (colCyclesSegment != null) {
      try {
        NativeLibLoader.fixate_get_column_cycles.invoke(engineHandle, colCyclesSegment)
        val cycles = (0 until fieldCount).map { i =>
          (schema.fieldNames(i), colCyclesSegment.get(ValueLayout.JAVA_LONG, i * 8L))
        }
        val parsedCycles = cycles.filter(_._2 > 0)
        if (parsedCycles.nonEmpty) {
          formatColumnCycles(sb, parsedCycles, recordsEmitted)
        }
      } catch {
        case _: Throwable =>
      }
    }
  }

  private def formatColumnCycles(sb: StringBuilder, parsedCycles: Seq[(String, Long)], recordsEmitted: Long): Unit = {
    val totalCycles = parsedCycles.map(_._2).sum.toDouble
    val avgCycles = if (recordsEmitted > 0) totalCycles / recordsEmitted else 0.0
    
    sb.append(f"\n  -> Column Performance Profiling Summary:\n")
    sb.append(f"     [Average parse cycles: ${avgCycles.toLong}%,d cycles per row]\n")
    
    val sorted = parsedCycles.sortBy(-_._2)
    sb.append(f"     - Worst 5 performing columns (Slowest):\n")
    sorted.take(5).foreach { case (name, colCycles) =>
      val colPct = (colCycles / totalCycles) * 100.0
      val colAvg = if (recordsEmitted > 0) colCycles.toDouble / recordsEmitted else 0.0
      sb.append(f"       * $name%-20s: avg ${colAvg.toLong}%7d cycles ($colPct%5.2f%%)\n")
    }
    
    sb.append(f"     - Top 5 performing columns (Fastest):\n")
    sorted.reverse.take(5).foreach { case (name, colCycles) =>
      val colPct = (colCycles / totalCycles) * 100.0
      val colAvg = if (recordsEmitted > 0) colCycles.toDouble / recordsEmitted else 0.0
      sb.append(f"       * $name%-20s: avg ${colAvg.toLong}%7d cycles ($colPct%5.2f%%)\n")
    }
    if (sb.endsWith("\n")) sb.setLength(sb.length - 1)
  }
}
