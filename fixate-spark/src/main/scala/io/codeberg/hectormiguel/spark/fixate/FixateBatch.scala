package io.codeberg.hectormiguel.spark.fixate

import java.util
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.connector.read._
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.sql.sources
import org.apache.spark.util.{SerializableConfiguration, LongAccumulator}
import io.codeberg.hectormiguel.spark.fixate.compiler.FixateAggSpec

/**
 * Defines the physical batch scan execution unit.
 *
 * @param originalSchema Full table schema.
 * @param prunedSchema Pruned columns schema.
 * @param options Case-insensitive scan options.
 * @param limitValue Limit value pushed down.
 * @param pushedFilters Filters pushed down.
 * @param aggSpec Pushed aggregate spec, if any.
 */
class FixateBatch(
    val originalSchema: StructType,
    val prunedSchema: StructType,
    val options: CaseInsensitiveStringMap,
    val limitValue: Int,
    val pushedFilters: Array[sources.Filter],
    val aggSpec: Option[FixateAggSpec] = None,
    val uncompressedAcc: LongAccumulator = null
) extends Batch {
  
  /**
   * Plans the input partitions.
   * Resolves the configured path into one partition per matching file.
   *
   * @return Array of InputPartition objects.
   */
  override def planInputPartitions(): Array[InputPartition] = {
    val path = options.get("path")
    if (path == null) {
      throw new IllegalArgumentException("Option 'path' must be specified for Fixate data source")
    }
    val statuses = resolveFileStatuses(path)
    statuses.zipWithIndex.map { case (status, index) =>
      new FixateInputPartition(status.getPath.toString, index, status.getLen)
    }.asInstanceOf[Array[InputPartition]]
  }

  /**
   * Resolves the file statuses matching the given path using Hadoop FileSystem APIs.
   *
   * @param path File path or glob pattern.
   * @return Array of FileStatus objects.
   */
  private def resolveFileStatuses(path: String): Array[org.apache.hadoop.fs.FileStatus] = {
    val hadoopConf = SparkSession.active.sparkContext.hadoopConfiguration
    val pathObj = new org.apache.hadoop.fs.Path(path)
    val fs = pathObj.getFileSystem(hadoopConf)
    val globbed = Option(fs.globStatus(pathObj)).getOrElse(Array.empty)
    val statuses = if (globbed.isEmpty) {
      resolveSingleOrDirectory(fs, pathObj)
    } else {
      globbed.flatMap(status => resolveDirectoryOrFile(fs, status))
    }
    if (statuses.isEmpty) {
      throw new java.io.FileNotFoundException(s"No files matched path: $path")
    }
    statuses
  }

  /**
   * Resolves a non-glob path to either its single file status or all files inside the directory.
   */
  private def resolveSingleOrDirectory(
      fs: org.apache.hadoop.fs.FileSystem,
      path: org.apache.hadoop.fs.Path
  ): Array[org.apache.hadoop.fs.FileStatus] = {
    if (!fs.exists(path)) {
      throw new java.io.FileNotFoundException(s"Path does not exist: $path")
    }
    resolveDirectoryOrFile(fs, fs.getFileStatus(path))
  }

  /**
   * Returns files in a directory or the file status itself.
   */
  private def resolveDirectoryOrFile(
      fs: org.apache.hadoop.fs.FileSystem,
      status: org.apache.hadoop.fs.FileStatus
  ): Array[org.apache.hadoop.fs.FileStatus] = {
    if (status.isDirectory) {
      fs.listStatus(status.getPath).filter(_.isFile)
    } else {
      Array(status)
    }
  }

  /**
   * Creates the reader factory.
   *
   * @return A PartitionReaderFactory instance.
   */
  override def createReaderFactory(): PartitionReaderFactory = {
    val optionsMap = new util.HashMap[String, String](options)
    val hadoopConf = SparkSession.active.sparkContext.hadoopConfiguration
    val serializableConf = new SerializableConfiguration(hadoopConf)
    new FixatePartitionReaderFactory(originalSchema, prunedSchema, optionsMap, serializableConf, limitValue, pushedFilters, aggSpec, uncompressedAcc)
  }
}
