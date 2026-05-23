package org.apache.spark.sql.connector.read.fixate

import org.apache.spark.executor.InputMetrics

/**
 * Accessor object to interface with Spark's package-private InputMetrics methods.
 * Since this is defined under the org.apache.spark package namespace, it can
 * access private[spark] components like incBytesRead without resorting to reflection.
 */
object InputMetricsAccessor {

  def incBytesRead(metrics: InputMetrics, bytes: Long): Unit = {
    metrics.incBytesRead(bytes)
  }
}
