package org.apache.spark.sql.connector.read.fixate

import org.apache.spark.rdd.InputFileBlockHolder

/**
 * Accessor object to interface with Spark's package-private InputFileBlockHolder.
 * Since this is defined under the org.apache.spark package namespace, it can
 * access private[spark] components without resorting to reflection.
 */
object InputFileBlockHolderAccessor {

  def set(filePath: String, startOffset: Long, length: Long): Unit = {
    InputFileBlockHolder.set(filePath, startOffset, length)
  }

  def unset(): Unit = {
    InputFileBlockHolder.unset()
  }
}
