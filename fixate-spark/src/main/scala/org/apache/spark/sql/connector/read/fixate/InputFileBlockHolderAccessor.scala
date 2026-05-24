package org.apache.spark.sql.connector.read.fixate

import org.apache.spark.rdd.InputFileBlockHolder

/**
 * Accessor object to interface with Spark's package-private InputFileBlockHolder.
 * Since this is defined under the org.apache.spark package namespace, it can
 * access private[spark] components without resorting to reflection.
 */
object InputFileBlockHolderAccessor {

  /**
   * Records the input file block currently being read so Spark's `input_file_name()` and
   * related functions resolve correctly for emitted rows.
   *
   * @param filePath    Path of the file being read.
   * @param startOffset Start offset of the block within the file.
   * @param length      Length of the block, or -1 for the whole file.
   */
  def set(filePath: String, startOffset: Long, length: Long): Unit = {
    InputFileBlockHolder.set(filePath, startOffset, length)
  }

  /**
   * Clears the current input file block (called when the partition reader closes).
   */
  def unset(): Unit = {
    InputFileBlockHolder.unset()
  }
}
