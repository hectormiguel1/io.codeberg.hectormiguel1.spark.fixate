package io.codeberg.hectormiguel.spark.fixate

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileStatus, FileSystem, Path}

/**
 * Resolves a configured `path` (single file, directory, or glob) into the set of data-file
 * statuses to read. Extracted from `FixateBatch` so both partition planning
 * (`FixateBatch.planInputPartitions`) and statistics estimation
 * (`FixateStatistics.estimate` via `FixateScan.estimateStatistics`) share one implementation
 * and produce a consistent file list.
 */
object FixateFileLister {

  /**
   * Resolves the file statuses matching `path` using Hadoop FileSystem APIs.
   *
   * @param path  File path, directory, or glob pattern (must be non-null).
   * @param conf  Hadoop configuration.
   * @return Non-empty array of file `FileStatus` (throws if nothing matches).
   */
  def listFiles(path: String, conf: Configuration): Array[FileStatus] = {
    if (path == null) {
      throw new IllegalArgumentException("Option 'path' must be specified for Fixate data source")
    }
    val pathObj = new Path(path)
    val fs = pathObj.getFileSystem(conf)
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

  /** Resolves a non-glob path to its single file status or all files inside the directory. */
  private def resolveSingleOrDirectory(fs: FileSystem, path: Path): Array[FileStatus] = {
    if (!fs.exists(path)) {
      throw new java.io.FileNotFoundException(s"Path does not exist: $path")
    }
    resolveDirectoryOrFile(fs, fs.getFileStatus(path))
  }

  /** Returns the files in a directory, or the file status itself. */
  private def resolveDirectoryOrFile(fs: FileSystem, status: FileStatus): Array[FileStatus] = {
    if (status.isDirectory) {
      fs.listStatus(status.getPath).filter(_.isFile)
    } else {
      Array(status)
    }
  }
}
