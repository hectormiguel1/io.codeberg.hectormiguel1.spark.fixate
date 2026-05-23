package io.codeberg.hectormiguel.spark.fixate.config

/**
 * Global optimization and boundary constants for the E2E pipeline.
 */
object FixateConstants {
  /**
   * The maximum number of rows retrieved in a single batched critical downcall.
   */
  val MAX_BATCH_SIZE: Int = 2048
}
