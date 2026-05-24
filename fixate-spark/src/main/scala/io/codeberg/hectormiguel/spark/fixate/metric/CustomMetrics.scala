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
 * Metric for parser input-wait (empty) stalls count.
 */
class EmptyStallsCountMetric extends CustomSumMetric {
  override def name(): String = "empty_stalls_count"
  override def description(): String = "Parser input-wait stalls (count)"
}

/**
 * Metric for parser input-wait (empty) stalls duration.
 */
class EmptyStallsTimeMetric extends CustomSumMetric {
  override def name(): String = "empty_stalls_time_ms"
  override def description(): String = "Parser input-wait stalled duration (ms)"
}

/**
 * Metric for the total uncompressed (decompressed) bytes processed. Summed across tasks in
 * the Spark SQL UI to report the full uncompressed footprint of the scan.
 */
class UncompressedBytesReadMetric extends CustomSumMetric {
  override def name(): String = "uncompressed_bytes_read"
  override def description(): String = "Total uncompressed bytes read"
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
