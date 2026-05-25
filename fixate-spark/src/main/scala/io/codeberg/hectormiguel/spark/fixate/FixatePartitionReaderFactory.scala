package io.codeberg.hectormiguel.spark.fixate

import java.util
import org.apache.spark.util.{SerializableConfiguration, LongAccumulator}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.connector.read._
import org.apache.spark.sql.types.StructType
import io.codeberg.hectormiguel.spark.fixate.compiler.{FixateAggSpec, FixatePredicateCompiler}

/**
 * Factory class for producing FixatePartitionReaders.
 *
 * @param originalSchema The original, unpruned schema defined on the table.
 * @param prunedSchema The requested schema after column pruning.
 * @param options User options passed to the reader.
 * @param serializableConf Serializable Hadoop Configuration wrapper.
 * @param limitValue The limit of rows to read.
 * @param pushedFilters The filters pushed down by Spark.
 * @param aggSpec Pushed aggregate spec, if any.
 */
class FixatePartitionReaderFactory(
    val originalSchema: StructType,
    val prunedSchema: StructType,
    val options: util.Map[String, String],
    val serializableConf: SerializableConfiguration,
    val limitValue: Int,
    val program: FixatePredicateCompiler.PredicateProgram,
    val aggSpec: Option[FixateAggSpec] = None,
    val uncompressedAcc: LongAccumulator = null,
    val sampleFraction: Double = 0.0,
    val sampleSeed: Long = 0L,
    val partitionShortCircuit: Boolean = false
) extends PartitionReaderFactory {

  /**
   * Creates a PartitionReader for the given InputPartition.
   *
   * @param partition The partition specification.
   * @return A PartitionReader instance.
   */
  override def createReader(partition: InputPartition): PartitionReader[InternalRow] = {
    val p = partition.asInstanceOf[FixateInputPartition]
    val ctx = FixateReaderContext(
      p.path, p.fileIndex, p.fileSize, originalSchema, prunedSchema, options, serializableConf, limitValue, program, aggSpec, uncompressedAcc, sampleFraction, sampleSeed, partitionShortCircuit
    )
    new FixatePartitionReader(ctx)
  }
}
