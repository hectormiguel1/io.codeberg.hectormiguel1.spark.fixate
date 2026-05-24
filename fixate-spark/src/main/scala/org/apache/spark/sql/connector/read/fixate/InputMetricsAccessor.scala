package org.apache.spark.sql.connector.read.fixate

import org.apache.spark.executor.InputMetrics

/**
 * Accessor object to interface with Spark's package-private InputMetrics methods.
 * Since this is defined under the org.apache.spark package namespace, it can
 * access private[spark] components like incBytesRead without resorting to reflection.
 */
object InputMetricsAccessor {

  /**
   * Adds to the task's input bytes-read metric (delegates to the package-private
   * InputMetrics.incBytesRead).
   *
   * @param metrics The task's InputMetrics.
   * @param bytes   Number of bytes to add to the counter.
   */
  def incBytesRead(metrics: InputMetrics, bytes: Long): Unit = {
    metrics.incBytesRead(bytes)
  }
}
