package io.codeberg.hectormiguel.spark.fixate

import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
import scala.collection.mutable.ListBuffer

/** SparkListener implementation that aggregates custom task metrics from executor runs.
 *
 * Intercepts TaskEnd events sent to the driver and accumulates off-heap ring buffer
 * stall times and counts.
 */
class BenchmarkMetricListener extends SparkListener {
  private val taskEndEvents = ListBuffer.empty[SparkListenerTaskEnd]

  private val targetMetricNames = Seq(
    "rb1_full_stalls_count",
    "rb1_full_stalls_time_ms",
    "rb2_full_stalls_count",
    "rb2_full_stalls_time_ms",
    "rb2_empty_stalls_count",
    "rb2_empty_stalls_time_ms",
    "splits_count",
    "size_of_files"
  )

  /** Resets the accumulated task end events.
   */
  def clear(): Unit = synchronized {
    taskEndEvents.clear()
  }

  /** Invoked when a stage task completes. Accumulates the event for metrics reporting.
   *
   * @param taskEnd The task end event details.
   */
  override def onTaskEnd(taskEnd: SparkListenerTaskEnd): Unit = synchronized {
    taskEndEvents += taskEnd
  }

  /** Aggregates and returns all custom task metrics captured by the listener.
   *
   * @return A map of metric names to accumulated sum values.
   */
  def getAggregatedMetrics: Map[String, Long] = synchronized {
    var aggregated = Map.empty[String, Long]
    taskEndEvents.foreach { event =>
      if (event.taskInfo != null) {
        event.taskInfo.accumulables.foreach { acc =>
          if (acc.name.isDefined) {
            val name = acc.name.get
            val cleanName = if (name.startsWith("metric.")) name.substring(7) else name
            if (targetMetricNames.contains(cleanName)) {
              val longVal = getAccumulatorValue(acc)
              aggregated = aggregated + (cleanName -> (aggregated.getOrElse(cleanName, 0L) + longVal))
            }
          }
        }
      }
    }
    aggregated
  }



  /** Prints file processing stats (average time, slowest, fastest).
   */
  def printFileProcessingStats(): Unit = synchronized {
    val taskDurations = ListBuffer.empty[(Int, Long, Double, Int, Long)] // (fileIndex, fileSize, durationSeconds, stageId, taskId)
    
    taskEndEvents.foreach { event =>
      if (event.taskInfo != null) {
        var fileIdx = -1
        var fileSize = -1L
        event.taskInfo.accumulables.foreach { acc =>
          if (acc.name.isDefined) {
            val name = acc.name.get
            val cleanName = if (name.startsWith("metric.")) name.substring(7) else name
            if (cleanName == "file_index") {
              fileIdx = getAccumulatorValue(acc).toInt
            } else if (cleanName == "size_of_files") {
              fileSize = getAccumulatorValue(acc)
            }
          }
        }
        if (fileIdx != -1) {
          val durSec = event.taskInfo.duration / 1000.0
          taskDurations += ((fileIdx, fileSize, durSec, event.stageId, event.taskInfo.taskId))
        }
      }
    }
    
    if (taskDurations.nonEmpty) {
      logFileDurations(taskDurations)
    }
  }

  private def logFileDurations(taskDurations: ListBuffer[(Int, Long, Double, Int, Long)]): Unit = {
    val totalSec = taskDurations.map(_._3).sum
    val avgSec = totalSec / taskDurations.size
    val slowest = taskDurations.maxBy(_._3)
    val fastest = taskDurations.minBy(_._3)
    
    println(f"    [File Processing Stats]")
    println(f"      -> Average processing time per file : $avgSec%.3f seconds")
    println(f"      -> Slowest file: index ${slowest._1 + 1} (${slowest._2 / (1024.0 * 1024.0)}%.2f MB) took ${slowest._3}%.3f seconds (Stage ${slowest._4}, Task ${slowest._5})")
    println(f"      -> Fastest file: index ${fastest._1 + 1} (${fastest._2 / (1024.0 * 1024.0)}%.2f MB) took ${fastest._3}%.3f seconds (Stage ${fastest._4}, Task ${fastest._5})")
  }

  private def getAccumulatorValue(acc: org.apache.spark.scheduler.AccumulableInfo): Long = {
    val rawValue = acc.update.getOrElse(acc.value.getOrElse(0L))
    rawValue match {
      case l: Long => l
      case l: java.lang.Long => l.longValue()
      case i: Int => i.toLong
      case i: java.lang.Integer => i.longValue()
      case s: String => try { s.toLong } catch { case _: Throwable => 0L }
      case _ => 0L
    }
  }
}
