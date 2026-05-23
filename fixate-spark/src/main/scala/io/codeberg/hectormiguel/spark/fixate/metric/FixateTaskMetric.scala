package io.codeberg.hectormiguel.spark.fixate.metric

import org.apache.spark.sql.connector.metric.CustomTaskMetric

/**
 * Custom task metric used for reporting partition reader telemetry.
 *
 * @param metricName Name of the telemetry metric.
 * @param metricValue Current measured value of the metric.
 */
case class FixateTaskMetric(metricName: String, metricValue: Long) extends CustomTaskMetric {
  /**
   * Returns the name of the custom metric.
   *
   * @return The metric name string.
   */
  override def name(): String = metricName

  /**
   * Returns the value of the custom metric.
   *
   * @return The metric value long.
   */
  override def value(): Long = metricValue
}
