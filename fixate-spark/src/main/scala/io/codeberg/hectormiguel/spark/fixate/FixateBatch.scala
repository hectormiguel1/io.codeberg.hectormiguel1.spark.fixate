package io.codeberg.hectormiguel.spark.fixate

import java.util
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.connector.read._
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.util.{SerializableConfiguration, LongAccumulator}
import io.codeberg.hectormiguel.spark.fixate.compiler.{FixateAggSpec, FixatePredicateCompiler}

/**
 * Defines the physical batch scan execution unit.
 *
 * @param originalSchema Full table schema.
 * @param prunedSchema Pruned columns schema.
 * @param options Case-insensitive scan options.
 * @param limitValue Limit value pushed down.
 * @param program Compiled native filter program (leaf comparisons + AND/OR/NOT node tree).
 * @param aggSpec Pushed aggregate spec, if any.
 */
class FixateBatch(
    val originalSchema: StructType,
    val prunedSchema: StructType,
    val options: CaseInsensitiveStringMap,
    val limitValue: Int,
    val program: FixatePredicateCompiler.PredicateProgram,
    val aggSpec: Option[FixateAggSpec] = None,
    val uncompressedAcc: LongAccumulator = null,
    val sampleFraction: Double = 0.0,
    val sampleSeed: Long = 0L,
    val partitionShortCircuit: Boolean = false
) extends Batch {
  
  /**
   * Plans the input partitions.
   * Resolves the configured path into one partition per matching file.
   *
   * @return Array of InputPartition objects.
   */
  override def planInputPartitions(): Array[InputPartition] = {
    val hadoopConf = SparkSession.active.sparkContext.hadoopConfiguration
    val statuses = FixateFileLister.listFiles(options.get("path"), hadoopConf)
    statuses.zipWithIndex.map { case (status, index) =>
      new FixateInputPartition(status.getPath.toString, index, status.getLen)
    }.asInstanceOf[Array[InputPartition]]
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
    new FixatePartitionReaderFactory(originalSchema, prunedSchema, optionsMap, serializableConf, limitValue, program, aggSpec, uncompressedAcc, sampleFraction, sampleSeed, partitionShortCircuit)
  }
}
