package io.codeberg.hectormiguel.spark.fixate

import java.io.{File, FileOutputStream}
import java.nio.file.Files
import java.util.zip.GZIPOutputStream
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.execution.ExplainMode
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * Shared base for the new edge-case specs. Mirrors the SparkSession setup, temp-dir
 * handling, and file-writing helpers of FixateSpec so the new specs stay consistent
 * with the existing conventions without editing the large FixateSpec.scala.
 */
trait FixateTestBase extends AnyFunSuite with Matchers with BeforeAndAfterAll {

  protected var spark: SparkSession = _
  protected var tempDir: File = _

  protected val FORMAT = "io.codeberg.hectormiguel.spark.fixate.FixateDataSource"

  override def beforeAll(): Unit = {
    super.beforeAll()
    spark = SparkSession.builder()
      .appName(getClass.getSimpleName)
      .master("local[2]")
      .config("spark.sql.catalog.local", "org.apache.spark.sql.connector.catalog.InMemoryCatalog")
      .getOrCreate()
    tempDir = Files.createTempDirectory(s"fixate-${getClass.getSimpleName}-").toFile
  }

  override def afterAll(): Unit = {
    try {
      if (spark != null) spark.stop()
      if (tempDir != null) deleteRecursively(tempDir)
    } finally {
      super.afterAll()
    }
  }

  private def deleteRecursively(file: File): Unit = {
    if (file.isDirectory) file.listFiles().foreach(deleteRecursively)
    file.delete()
  }

  /** Writes a plain (uncompressed) text file and returns its absolute path. */
  protected def writeTextFile(filename: String, content: String): String = {
    val file = new File(tempDir, filename)
    val fos = new FileOutputStream(file)
    try fos.write(content.getBytes("UTF-8")) finally fos.close()
    file.getAbsolutePath
  }

  /** Writes a gzip-compressed text file and returns its absolute path. */
  protected def writeGzipFile(filename: String, content: String): String = {
    val file = new File(tempDir, filename)
    val gzos = new GZIPOutputStream(new FileOutputStream(file))
    try gzos.write(content.getBytes("UTF-8")) finally gzos.close()
    file.getAbsolutePath
  }

  /** Concatenates an exception's full cause-chain messages, for error assertions. */
  protected def messageChain(t: Throwable): String = {
    val sb = new StringBuilder
    var cur: Throwable = t
    while (cur != null) {
      if (cur.getMessage != null) sb.append(cur.getMessage).append(" | ")
      cur = cur.getCause
    }
    sb.toString
  }

  /** The simple-mode physical-plan string, used to assert PushedFilters/PushedAggregation. */
  protected def planOf(df: org.apache.spark.sql.DataFrame): String =
    df.queryExecution.explainString(ExplainMode.fromString("simple"))
}
