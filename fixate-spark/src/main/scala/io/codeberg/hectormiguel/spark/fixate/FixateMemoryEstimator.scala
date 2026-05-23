package io.codeberg.hectormiguel.spark.fixate

import org.apache.spark.sql.types._

object FixateMemoryEstimator {

  case class Recommendation(
      rb1Size: Long,
      rb2Slots: Int, // Obsolete after thread merge, kept for compatibility
      ioBufferSize: Int,
      maxRowSize: Long,
      totalOffHeapMemoryBytes: Long
  )

  /**
   * Estimates the optimal ring buffer configurations and overall off-heap memory 
   * footprint based on the schema's shape, record properties, and target GC pause tolerance.
   *
   * @param schema The Spark schema of the table.
   * @param avgUncompressedRecordLength Expected average length of a raw record in bytes.
   * @param avgCompressionRatio Estimated GZIP compression ratio (e.g. 0.20 for 20% compressed size).
   * @param targetGcPauseMs JVM Garbage Collection pause tolerance to absorb in milliseconds.
   * @param throughputRowsPerSec Expected parsing throughput (e.g., 150000 rows/sec).
   * @return A recommendation containing optimal rb1_size, rb2_slots, io_buffer_size and total off-heap bytes.
   */
  def estimate(
      schema: StructType,
      avgUncompressedRecordLength: Int,
      avgCompressionRatio: Double = 0.20,
      targetGcPauseMs: Int = 50,
      throughputRowsPerSec: Int = 150000
  ): Recommendation = {
    // 1. Calculate estimated max row size for UnsafeRow pool
    val maxRowSize = calculateMaxRowSize(schema)
    
    // 2. Recommend rb2_slots (obsolete after thread merge, but kept for API compatibility)
    val recommendedSlots = {
      val rawSlots = (throughputRowsPerSec.toDouble * (targetGcPauseMs.toDouble / 1000.0)).toInt
      // Align to power of two, minimum 1024, maximum 16384 (to control off-heap footprint)
      Math.max(1024, Math.min(16384, roundToPowerOfTwo(rawSlots)))
    }

    // 3. Recommend rb1_size (Ring Buffer 1 compressed size)
    // Decompressor works best with 1MB - 4MB blocks. If records are large, increase size.
    val recommendedRb1 = {
      val recordBlockBytes = avgUncompressedRecordLength.toLong * recommendedSlots / 4
      val compressedBytes = (recordBlockBytes.toDouble * avgCompressionRatio).toLong
      // Clamp between 1MB and 8MB
      Math.max(1024 * 1024L, Math.min(8 * 1024 * 1024L, roundToPowerOfTwoLong(compressedBytes)))
    }

    // Recommend io_buffer_size (JVM heap read buffer) to match rb1 chunking and prevent stalls
    val recommendedIoBuffer = {
      val rawIo = recommendedRb1 / 2
      Math.max(64 * 1024L, Math.min(1024 * 1024L, roundToPowerOfTwoLong(rawIo))).toInt
    }

    // 4. Estimate total off-heap memory size (replicates Odin's fixate_get_required_memory_size)
    val engineInstanceSize = 400L // Size of EngineInstance struct in Odin
    val fieldDefSize = 64L // Size of FieldDefinition struct
    val numFields = countFieldsRecursive(schema)
    val blueprintsSize = fieldDefSize * numFields
    
    val rb1HeaderSize = 40L
    val rb1Total = rb1HeaderSize + recommendedRb1 + 64
    
    // Single row buffer allocation
    val rowBufferAllocation = maxRowSize + 65536 + 64
    
    val localDecompressBuffer = 1024 * 1024L + 64 // 1MB local decomp buffer
    val alignmentSafety = 128 * 1024L // 128KB safety buffer
    
    // Filters and telemetry safety allocations
    val filterCount = 4
    val filterDefSize = 40L
    val filtersSize = filterCount * filterDefSize + 16384
    val colCyclesSize = numFields * 8 + 64

    val totalMemoryBytes = (engineInstanceSize + 64) +
      (blueprintsSize + 64) * 3 + // main, header, trailer blueprints
      rb1Total +
      rowBufferAllocation +
      localDecompressBuffer +
      alignmentSafety +
      filtersSize +
      colCyclesSize

    Recommendation(
      rb1Size = recommendedRb1,
      rb2Slots = recommendedSlots,
      ioBufferSize = recommendedIoBuffer,
      maxRowSize = maxRowSize,
      totalOffHeapMemoryBytes = totalMemoryBytes
    )
  }

  /**
   * Outputs a beautifully formatted text report to stdout summarizing inputs and suggestions.
   */
  def printReport(
      schema: StructType,
      avgUncompressedRecordLength: Int,
      avgCompressionRatio: Double = 0.20,
      targetGcPauseMs: Int = 50,
      throughputRowsPerSec: Int = 150000
  ): Unit = {
    val rec = estimate(schema, avgUncompressedRecordLength, avgCompressionRatio, targetGcPauseMs, throughputRowsPerSec)
    println("==================================================")
    println("      FIXATE OFF-HEAP MEMORY ESTIMATOR REPORT     ")
    println("==================================================")
    println(f"Input Parameters:")
    println(f"  -> Number of Schema Columns        : ${schema.fields.length}")
    println(f"  -> Avg Uncompressed Record Length  : $avgUncompressedRecordLength%,d bytes")
    println(f"  -> Expected GZIP Compression Ratio : ${avgCompressionRatio * 100.0}%.1f%%")
    println(f"  -> Target GC Pause Tolerance       : $targetGcPauseMs ms")
    println(f"  -> Target Parsing Throughput       : $throughputRowsPerSec%,d rows/sec")
    println("--------------------------------------------------")
    println("Recommendations:")
    println(f"  -> Option 'rb1_size'  (Buffer 1)   : ${rec.rb1Size} bytes (${rec.rb1Size / (1024 * 1024.0)}%.1f MB)")
    println(f"  -> Option 'io_buffer_size' (Heap IO) : ${rec.ioBufferSize} bytes (${rec.ioBufferSize / 1024} KB)")
    println(f"  -> Option 'rb2_slots' (Buffer 2)   : ${rec.rb2Slots} slots (Note: Obsolete/ignored post-thread-merge)")
    println(f"  -> Estimated Max UnsafeRow Size    : ${rec.maxRowSize} bytes")
    println("--------------------------------------------------")
    println("Footprint:")
    println(f"  -> Total Required Off-Heap Memory  : ${rec.totalOffHeapMemoryBytes.toDouble / (1024 * 1024.0)}%.2f MB")
    println("==================================================")
  }

  private def countFieldsRecursive(dt: DataType): Int = dt match {
    case st: StructType =>
      1 + st.fields.map(f => countFieldsRecursive(f.dataType)).sum
    case at: ArrayType =>
      1 + countFieldsRecursive(at.elementType)
    case _ =>
      1
  }

  private def calculateMaxRowSize(dt: DataType): Long = dt match {
    case st: StructType =>
      val numFields = st.fields.length
      val nullBitsetWords = (numFields + 63) / 64
      val nullBitsetSize = nullBitsetWords * 8
      val fixedFieldsSize = numFields * 8
      
      val variableSize = st.fields.map { f =>
        val childSize = calculateMaxRowSize(f.dataType)
        f.dataType match {
          case StringType => 64L // Assume average max string size
          case _: StructType => childSize + 8 // Nested struct has inline pointer header
          case _: ArrayType => childSize + 8
          case _ => 0L
        }
      }.sum
      
      nullBitsetSize + fixedFieldsSize + variableSize

    case at: ArrayType =>
      val elements = 32 // Assume max 32 elements for sizing
      val headerSize = 8L
      val nullBitsetWords = (elements + 63) / 64
      val nullBitsetSize = nullBitsetWords * 8
      val elementSize = at.elementType match {
        case StringType => 64L
        case st: StructType => calculateMaxRowSize(st)
        case BooleanType => 1L
        case _ => 8L
      }
      headerSize + nullBitsetSize + elements * elementSize

    case _ =>
      8L
  }

  private def roundToPowerOfTwo(v: Int): Int = {
    var x = v - 1
    x |= x >> 1
    x |= x >> 2
    x |= x >> 4
    x |= x >> 8
    x |= x >> 16
    x + 1
  }

  private def roundToPowerOfTwoLong(v: Long): Long = {
    var x = v - 1
    x |= x >> 1
    x |= x >> 2
    x |= x >> 4
    x |= x >> 8
    x |= x >> 16
    x |= x >> 32
    x + 1
  }
}
