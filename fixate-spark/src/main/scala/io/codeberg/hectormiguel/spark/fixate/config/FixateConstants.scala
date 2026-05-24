package io.codeberg.hectormiguel.spark.fixate.config

/**
 * Global optimization and boundary constants for the E2E pipeline.
 */
object FixateConstants {
  /**
   * The maximum number of rows retrieved in a single batched critical downcall.
   */
  val MAX_BATCH_SIZE: Int = 2048

  /**
   * Size of the native decode buffer (local_buf) — the buffer inflate decompresses into and
   * the parser consumes from. Intentionally a small FIXED size, decoupled from io_buffer_size
   * (the disk-read chunk): the two are independent concerns. A perf profile showed inflate's
   * CPU share rising monotonically with this buffer (3.5% at 1 MB -> 4.4% at 4 MB -> 5.5% at
   * 16 MB) because a larger buffer spills L2 and makes inflate's sequential output writes miss
   * cache, while the parser saw no i-cache benefit from running longer between refills. So
   * smaller is better, floored only by the need to comfortably exceed one record (~KB).
   */
  val DECODE_BUFFER_SIZE: Long = 1024L * 1024L
}
