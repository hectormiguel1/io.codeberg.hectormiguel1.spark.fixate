package io.codeberg.hectormiguel.spark.fixate

import org.apache.spark.sql.connector.read.InputPartition

/**
 * Input partition targeting a specific file path.
 *
 * @param path File system path.
 */
class FixateInputPartition(
    val path: String,
    val fileIndex: Int,
    val fileSize: Long
) extends InputPartition
