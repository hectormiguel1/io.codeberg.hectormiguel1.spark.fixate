package io.codeberg.hectormiguel.spark.fixate.metric

import org.apache.spark.sql.connector.metric.CustomSumMetric

/**
 * Metric for Ring Buffer 1 full stalls count.
 */
class RingBuffer1FullStallsCountMetric extends CustomSumMetric {
  override def name(): String = "rb1_full_stalls_count"
  override def description(): String = "Thread 1 (Scala Reader) Ring Buffer 1 Full Stalls (Count)"
}

/**
 * Metric for Ring Buffer 1 full stalls duration.
 */
class RingBuffer1FullStallsTimeMetric extends CustomSumMetric {
  override def name(): String = "rb1_full_stalls_time_ms"
  override def description(): String = "Thread 1 (Scala Reader) Ring Buffer 1 Stalled Duration (ms)"
}

/**
 * Metric for Ring Buffer 2 full stalls count.
 */
class RingBuffer2FullStallsCountMetric extends CustomSumMetric {
  override def name(): String = "rb2_full_stalls_count"
  override def description(): String = "Thread 2 (Odin Parser) Ring Buffer 2 Full Stalls (Count)"
}

/**
 * Metric for Ring Buffer 2 full stalls duration.
 */
class RingBuffer2FullStallsTimeMetric extends CustomSumMetric {
  override def name(): String = "rb2_full_stalls_time_ms"
  override def description(): String = "Thread 2 (Odin Parser) Ring Buffer 2 Stalled Duration (ms)"
}

/**
 * Metric for Ring Buffer 2 empty stalls count.
 */
class RingBuffer2EmptyStallsCountMetric extends CustomSumMetric {
  override def name(): String = "rb2_empty_stalls_count"
  override def description(): String = "Spark Executor Thread Ring Buffer 2 Empty Stalls (Count)"
}

/**
 * Metric for Ring Buffer 2 empty stalls duration.
 */
class RingBuffer2EmptyStallsTimeMetric extends CustomSumMetric {
  override def name(): String = "rb2_empty_stalls_time_ms"
  override def description(): String = "Spark Executor Thread Ring Buffer 2 Stalled Duration (ms)"
}

/**
 * Metric for splits count.
 */
class SplitsCountMetric extends CustomSumMetric {
  override def name(): String = "splits_count"
  override def description(): String = "Number of splits"
}

/**
 * Metric for the size of files read.
 */
class SizeOfFilesMetric extends CustomSumMetric {
  override def name(): String = "size_of_files"
  override def description(): String = "Total size of files (bytes)"
}

/**
 * Metric for file index (used internally by listener).
 */
class FileIndexMetric extends CustomSumMetric {
  override def name(): String = "file_index"
  override def description(): String = "File Index"
}
