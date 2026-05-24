package io.codeberg.hectormiguel.spark.fixate.metric

import java.lang.foreign.{MemorySegment, ValueLayout}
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
  var finalRb2FullStalls = 0L
  var finalRb2FullStallTimeNs = 0L
  var finalRb2EmptyStalls = 0L
  var finalRb2EmptyStallTimeNs = 0L

  /**
   * Reads standard diagnostic counters from the native engine.
   *
   * @return A tuple containing RB1 full count, RB1 full time, RB2 full count, RB2 full time,
   *         RB2 empty count, and RB2 empty time.
   */
  def getTelemetryCounters: (Long, Long, Long, Long, Long, Long) = {
    if (engineHandle != null && engineHandle.address() != 0) {
      try {
        NativeLibLoader.fixate_get_metrics.invoke(engineHandle, metricsSegment)
        (
          metricsSegment.get(ValueLayout.JAVA_LONG, 0),
          metricsSegment.get(ValueLayout.JAVA_LONG, 8),
          metricsSegment.get(ValueLayout.JAVA_LONG, 16),
          metricsSegment.get(ValueLayout.JAVA_LONG, 24),
          metricsSegment.get(ValueLayout.JAVA_LONG, 32),
          metricsSegment.get(ValueLayout.JAVA_LONG, 40)
        )
      } catch {
        case _: Throwable => (0L, 0L, 0L, 0L, 0L, 0L)
      }
    } else {
      (
        finalRb1FullStalls,
        finalRb1FullStallTimeNs,
        finalRb2FullStalls,
        finalRb2FullStallTimeNs,
        finalRb2EmptyStalls,
        finalRb2EmptyStallTimeNs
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
      finalRb2FullStalls = counters._3
      finalRb2FullStallTimeNs = counters._4
      finalRb2EmptyStalls = counters._5
      finalRb2EmptyStallTimeNs = counters._6

      // Verbose per-file telemetry is diagnostic only; emit at DEBUG and skip building
      // the report (and the fixate_get_column_cycles downcall) unless DEBUG is enabled.
      if (logger.isDebugEnabled) {
        logger.debug(buildTelemetryString(recordsEmitted).toString())
      }
    }
  }

  private def buildTelemetryString(recordsEmitted: Long): StringBuilder = {
    val rb1StallMs = finalRb1FullStallTimeNs / 1000000.0
    val rb2StallMs = finalRb2FullStallTimeNs / 1000000.0
    val rb2EmptyMs = finalRb2EmptyStallTimeNs / 1000000.0
    
    val rb1AvgStallMs = if (finalRb1FullStalls > 0) rb1StallMs / finalRb1FullStalls else 0.0
    val rb2AvgStallMs = if (finalRb2FullStalls > 0) rb2StallMs / finalRb2FullStalls else 0.0
    val rb2EmptyAvgMs = if (finalRb2EmptyStalls > 0) rb2EmptyMs / finalRb2EmptyStalls else 0.0
    
    val totalCompressedBytes = rb1Addr.get(ValueLayout.JAVA_LONG, 8)
    val sb = new StringBuilder()
    sb.append(f"[Fixate Telemetry] Path: $filePath\n")
    sb.append(f"  -> Total compressed bytes read               : $totalCompressedBytes\n")
    sb.append(f"  -> Total records parsed and emitted           : $recordsEmitted\n")
    sb.append(f"  -> Thread 1 (Scala Reader) RB1 Full Stalls   : $finalRb1FullStalls stalls, total stalled time = $rb1StallMs%.3f ms, avg stall time = $rb1AvgStallMs%.3f ms\n")
    sb.append(f"  -> Thread 2 (Odin Parser) RB2 Full Stalls    : $finalRb2FullStalls stalls, total stalled time = $rb2StallMs%.3f ms, avg stall time = $rb2AvgStallMs%.3f ms\n")
    sb.append(f"  -> Spark Executor Thread RB2 Empty Stalls    : $finalRb2EmptyStalls stalls, total stalled time = $rb2EmptyMs%.3f ms, avg stall time = $rb2EmptyAvgMs%.3f ms")
    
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
