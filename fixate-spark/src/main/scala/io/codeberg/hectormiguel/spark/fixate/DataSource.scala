package io.codeberg.hectormiguel.spark.fixate

import java.lang.foreign.{Arena, MemorySegment, ValueLayout}
import java.util
import java.util.concurrent.locks.LockSupport
import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.spark.SparkException
import org.apache.spark.TaskContext
import org.apache.spark.util.SerializableConfiguration
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.UnsafeRow
import org.apache.spark.sql.connector.catalog._
import org.apache.spark.sql.connector.expressions.Transform
import org.apache.spark.sql.connector.read._
import org.apache.spark.sql.connector.metric.{CustomMetric, CustomSumMetric}
import org.apache.spark.sql.types._
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.sql.sources


/**
 * Entry point for the Fixate fixed-width data source.
 * Hooked into Spark's DataSource V2 API.
 */
class FixateDataSource extends TableProvider {
  
  /**
   * Refuses to infer the schema. Fixate always requires an explicit schema.
   */
  override def inferSchema(options: CaseInsensitiveStringMap): StructType = {
    throw new IllegalArgumentException(
      "Fixate fixed-width data source requires a schema to be explicitly defined via .schema(...)"
    )
  }

  /**
   * Returns a scan table configured with the explicit schema.
   */
  override def getTable(
      schema: StructType,
      partitioning: Array[Transform],
      properties: util.Map[String, String]
  ): Table = {
    new FixateTable(schema, properties)
  }

  /**
   * Tells Spark that this data source supports user-specified schema.
   */
  override def supportsExternalMetadata(): Boolean = true
}

/**
 * Representation of a logical table for Fixate data source.
 */
class FixateTable(
    override val schema: StructType, 
    override val properties: util.Map[String, String]
) extends Table with SupportsRead {
  
  override def name(): String = "FixateTable"
  
  override def capabilities(): util.Set[TableCapability] = {
    util.EnumSet.of(TableCapability.BATCH_READ)
  }

  override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder = {
    new FixateScanBuilder(schema, options)
  }
}

/**
 * Scan builder that supports required column push-down, limit push-down, and filter push-down.
 */
class FixateScanBuilder(
    val schema: StructType, 
    val options: CaseInsensitiveStringMap
) extends ScanBuilder 
  with SupportsPushDownRequiredColumns 
  with SupportsPushDownLimit
  with SupportsPushDownFilters {
  
  private var prunedSchema: StructType = schema
  private var limitValue: Int = -1
  private var pushedFiltersArray: Array[sources.Filter] = Array.empty

  /**
   * Captures the pruned schema requested by Spark's optimizer.
   */
  override def pruneColumns(requiredSchema: StructType): Unit = {
    prunedSchema = requiredSchema
  }

  override def pushLimit(limit: Int): Boolean = {
    this.limitValue = limit
    // Return false so Spark still applies the limit as a safety check
    false
  }

  override def pushFilters(filters: Array[sources.Filter]): Array[sources.Filter] = {
    val (supported, unsupported) = filters.partition(isFilterSupported)
    this.pushedFiltersArray = supported
    unsupported
  }

  override def pushedFilters(): Array[sources.Filter] = pushedFiltersArray

  private def isFilterSupported(filter: sources.Filter): Boolean = {
    filter match {
      case sources.EqualTo(attr, _) => isAttributeSupported(attr)
      case sources.LessThan(attr, _) => isAttributeSupported(attr)
      case sources.LessThanOrEqual(attr, _) => isAttributeSupported(attr)
      case sources.GreaterThan(attr, _) => isAttributeSupported(attr)
      case sources.GreaterThanOrEqual(attr, _) => isAttributeSupported(attr)
      case _ => false
    }
  }

  private def isAttributeSupported(attr: String): Boolean = {
    val fieldIdx = schema.fieldNames.indexOf(attr)
    if (fieldIdx < 0) return false
    val dataType = schema.fields(fieldIdx).dataType
    dataType == StringType || dataType == IntegerType || dataType == LongType
  }

  override def build(): Scan = {
    new FixateScan(schema, prunedSchema, options, limitValue, pushedFiltersArray)
  }
}

/**
 * Defines the logical scan for the pruned schema.
 */
class FixateScan(
    val originalSchema: StructType,
    val prunedSchema: StructType, 
    val options: CaseInsensitiveStringMap,
    val limitValue: Int,
    val pushedFilters: Array[sources.Filter]
) extends Scan {
  
  override def readSchema(): StructType = prunedSchema
  
  override def toBatch(): Batch = {
    new FixateBatch(originalSchema, prunedSchema, options, limitValue, pushedFilters)
  }

  override def supportedCustomMetrics(): Array[CustomMetric] = {
    Array(
      new RingBuffer1FullStallsCountMetric(),
      new RingBuffer1FullStallsTimeMetric(),
      new RingBuffer2FullStallsCountMetric(),
      new RingBuffer2FullStallsTimeMetric(),
      new RingBuffer2EmptyStallsCountMetric(),
      new RingBuffer2EmptyStallsTimeMetric()
    )
  }
}

class RingBuffer1FullStallsCountMetric extends CustomSumMetric {
  override def name(): String = "rb1_full_stalls_count"
  override def description(): String = "Thread 1 (Scala Reader) Ring Buffer 1 Full Stalls (Count)"
}

class RingBuffer1FullStallsTimeMetric extends CustomSumMetric {
  override def name(): String = "rb1_full_stalls_time_ms"
  override def description(): String = "Thread 1 (Scala Reader) Ring Buffer 1 Stalled Duration (ms)"
}

class RingBuffer2FullStallsCountMetric extends CustomSumMetric {
  override def name(): String = "rb2_full_stalls_count"
  override def description(): String = "Thread 2 (Odin Parser) Ring Buffer 2 Full Stalls (Count)"
}

class RingBuffer2FullStallsTimeMetric extends CustomSumMetric {
  override def name(): String = "rb2_full_stalls_time_ms"
  override def description(): String = "Thread 2 (Odin Parser) Ring Buffer 2 Stalled Duration (ms)"
}

class RingBuffer2EmptyStallsCountMetric extends CustomSumMetric {
  override def name(): String = "rb2_empty_stalls_count"
  override def description(): String = "Spark Executor Thread Ring Buffer 2 Empty Stalls (Count)"
}

class RingBuffer2EmptyStallsTimeMetric extends CustomSumMetric {
  override def name(): String = "rb2_empty_stalls_time_ms"
  override def description(): String = "Spark Executor Thread Ring Buffer 2 Stalled Duration (ms)"
}

/**
 * Defines the physical batch scan execution unit.
 */
class FixateBatch(
    val originalSchema: StructType,
    val prunedSchema: StructType, 
    val options: CaseInsensitiveStringMap,
    val limitValue: Int,
    val pushedFilters: Array[sources.Filter]
) extends Batch {
  
  override def planInputPartitions(): Array[InputPartition] = {
    val path = options.get("path")
    if (path == null) {
      throw new IllegalArgumentException("Option 'path' must be specified for Fixate data source")
    }
    // Simple execution: single partition per path
    Array(new FixateInputPartition(path))
  }

  override def createReaderFactory(): PartitionReaderFactory = {
    val optionsMap = new util.HashMap[String, String](options)
    val hadoopConf = SparkSession.active.sparkContext.hadoopConfiguration
    val serializableConf = new SerializableConfiguration(hadoopConf)
    new FixatePartitionReaderFactory(originalSchema, prunedSchema, optionsMap, serializableConf, limitValue, pushedFilters)
  }
}

/**
 * Input partition targeting a specific file path.
 */
class FixateInputPartition(val path: String) extends InputPartition


