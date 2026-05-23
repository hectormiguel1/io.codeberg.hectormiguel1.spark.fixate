package io.codeberg.hectormiguel.spark.fixate

import java.lang.{Byte => JByte, Integer => JInteger, Long => JLong}
import java.lang.foreign.{Arena, MemorySegment, ValueLayout}
import java.lang.invoke.VarHandle
import java.util
import java.util.HashMap
import java.util.concurrent.locks.LockSupport
import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.spark.SparkException
import org.apache.spark.TaskContext
import org.apache.spark.util.SerializableConfiguration
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.UnsafeRow
import org.apache.spark.sql.connector.read._
import org.apache.spark.sql.connector.read.fixate.InputFileBlockHolderAccessor
import org.apache.spark.sql.connector.metric.CustomTaskMetric
import org.apache.spark.sql.types._
import org.apache.spark.sql.sources

/**
 * Factory class for producing FixatePartitionReaders.
 */
class FixatePartitionReaderFactory(
    val originalSchema: StructType,
    val prunedSchema: StructType, 
    val options: util.Map[String, String],
    val serializableConf: SerializableConfiguration,
    val limitValue: Int,
    val pushedFilters: Array[sources.Filter]
) extends PartitionReaderFactory {
  
  override def createReader(partition: InputPartition): PartitionReader[InternalRow] = {
    val p = partition.asInstanceOf[FixateInputPartition]
    new FixatePartitionReader(p.path, originalSchema, prunedSchema, options, serializableConf, limitValue, pushedFilters)
  }
}

/**
 * A partition reader that bridges the Spark Catalyst engine and the native Odin fixed-width parser.
 *
 * @param filePath Path of the file to be read.
 * @param originalSchema The original, unpruned schema defined on the table.
 * @param schema The requested schema after column pruning.
 * @param options User options passed to the reader.
 * @param serializableConf Serializable Hadoop Configuration wrapper.
 * @param limit The limit of rows to read.
 * @param pushedFilters The filters pushed down by Spark.
 */
class FixatePartitionReader(
    val filePath: String,
    val originalSchema: StructType,
    val schema: StructType,
    val options: util.Map[String, String],
    val serializableConf: SerializableConfiguration,
    val limit: Int,
    val pushedFilters: Array[sources.Filter]
) extends PartitionReader[InternalRow] {

  private val arena: Arena = Arena.ofShared()
  private var engineHandle: MemorySegment = MemorySegment.NULL
  private var readerThread: Thread = _
  private var destroyRequested: Boolean = false
  private var currentInternalRow: InternalRow = _
  
  private var rb1Addr: MemorySegment = MemorySegment.NULL
  private var rb1Capacity: Long = 0
  
  private var outSizeSegment: MemorySegment = _
  private var metricsSegment: MemorySegment = _
  private var colCyclesSegment: MemorySegment = _

  private var blueprintSegment: MemorySegment = _
  private var headerBlueprintSegment: MemorySegment = MemorySegment.NULL
  private var trailerBlueprintSegment: MemorySegment = MemorySegment.NULL
  private var configSegment: MemorySegment = _

  // Schema properties
  private val fieldCount: Int = schema.fields.length
  private var isClosed = false
  private var ioBufferSize: Int = 524288

  private var finalRb1FullStalls = 0L
  private var finalRb1FullStallTimeNs = 0L
  private var finalRb2FullStalls = 0L
  private var finalRb2FullStallTimeNs = 0L
  private var finalRb2EmptyStalls = 0L
  private var finalRb2EmptyStallTimeNs = 0L
  private var recordsEmitted = 0L

  // Initialization sequence
  compileSchema()
  parseConfig()
  initializeNativeEngine()
  startBackgroundReader()

  // Register TaskContext completion listener to prevent native memory leaks
  val taskContext = TaskContext.get()
  if (taskContext != null) {
    taskContext.addTaskCompletionListener[Unit](_ => close())
  }

  /**
   * Recursively compiles a Spark DataType into an off-heap FieldDefinition tree structure.
   */
  private def compileDataType(dataType: DataType, offset: Int, length: Int, parentSchema: Option[StructType], metadata: Metadata, arena: Arena): MemorySegment = {
    val fieldSeg = arena.allocate(Layouts.FieldDefinitionLayout)
    
    dataType match {
      case BooleanType =>
        fieldSeg.set(ValueLayout.JAVA_BYTE, 0, 6.toByte)
        fieldSeg.set(ValueLayout.JAVA_INT, 4, offset)
        fieldSeg.set(ValueLayout.JAVA_INT, 8, length)
        
        val trueValueStr = if (metadata != null && metadata.contains("true_value")) {
          metadata.getString("true_value")
        } else {
          ""
        }
        
        if (trueValueStr.nonEmpty) {
          val bytes = trueValueStr.getBytes("UTF-8")
          val strSeg = arena.allocate(ValueLayout.JAVA_BYTE.byteSize() * bytes.length, 1)
          MemorySegment.copy(MemorySegment.ofArray(bytes), 0L, strSeg, 0L, bytes.length)
          fieldSeg.set(ValueLayout.ADDRESS, 48, strSeg)
          fieldSeg.set(ValueLayout.JAVA_INT, 56, bytes.length)
        } else {
          fieldSeg.set(ValueLayout.ADDRESS, 48, MemorySegment.NULL)
          fieldSeg.set(ValueLayout.JAVA_INT, 56, 0)
        }

      case StringType =>
        fieldSeg.set(ValueLayout.JAVA_BYTE, 0, 0.toByte)
        fieldSeg.set(ValueLayout.JAVA_INT, 4, offset)
        fieldSeg.set(ValueLayout.JAVA_INT, 8, length)

      case IntegerType =>
        fieldSeg.set(ValueLayout.JAVA_BYTE, 0, 1.toByte)
        fieldSeg.set(ValueLayout.JAVA_INT, 4, offset)
        fieldSeg.set(ValueLayout.JAVA_INT, 8, length)

      case LongType =>
        fieldSeg.set(ValueLayout.JAVA_BYTE, 0, 2.toByte)
        fieldSeg.set(ValueLayout.JAVA_INT, 4, offset)
        fieldSeg.set(ValueLayout.JAVA_INT, 8, length)

      case dt: DecimalType =>
        fieldSeg.set(ValueLayout.JAVA_BYTE, 0, 5.toByte)
        fieldSeg.set(ValueLayout.JAVA_BYTE, 1, dt.precision.toByte)
        fieldSeg.set(ValueLayout.JAVA_BYTE, 2, dt.scale.toByte)
        fieldSeg.set(ValueLayout.JAVA_INT, 4, offset)
        fieldSeg.set(ValueLayout.JAVA_INT, 8, length)

      case st: StructType =>
        fieldSeg.set(ValueLayout.JAVA_BYTE, 0, 3.toByte)
        fieldSeg.set(ValueLayout.JAVA_INT, 4, offset)
        fieldSeg.set(ValueLayout.JAVA_INT, 8, length)
        
        val nestedFieldsSeg = arena.allocate(Layouts.FieldDefinitionLayout.byteSize() * st.fields.length, 8)
        
        val originalFieldsMap = {
          val map = new HashMap[String, (Int, Int)]()
          val refSchema = parentSchema.getOrElse(st)
          var currentOffset = 0
          for (i <- 0 until refSchema.fields.length) {
            val field = refSchema.fields(i)
            val metadata = field.metadata
            val len = if (metadata.contains("length")) {
              metadata.getLong("length").toInt
            } else {
              options.getOrDefault(s"col.${field.name}.length", "0").toInt
            }
            val off = if (metadata.contains("offset")) {
              metadata.getLong("offset").toInt
            } else {
              currentOffset
            }
            map.put(field.name, (off, len))
            currentOffset = off + len
          }
          map
        }
        
        for (i <- 0 until st.fields.length) {
          val child = st.fields(i)
          val (childOffset, childLength) = if (originalFieldsMap.containsKey(child.name)) {
            originalFieldsMap.get(child.name)
          } else {
            (0, 0)
          }
          
          val childParentSchema = child.dataType match {
            case childStruct: StructType if parentSchema.isDefined =>
              parentSchema.get.fields.find(_.name == child.name).map(_.dataType.asInstanceOf[StructType])
            case _ => None
          }
          
          val childSeg = compileDataType(child.dataType, childOffset, childLength, childParentSchema, child.metadata, arena)
          MemorySegment.copy(childSeg, 0L, nestedFieldsSeg, i * Layouts.FieldDefinitionLayout.byteSize(), Layouts.FieldDefinitionLayout.byteSize())
        }
        
        fieldSeg.set(ValueLayout.ADDRESS, 16, nestedFieldsSeg)
        fieldSeg.set(ValueLayout.JAVA_INT, 24, st.fields.length)

      case at: ArrayType =>
        fieldSeg.set(ValueLayout.JAVA_BYTE, 0, 4.toByte)
        fieldSeg.set(ValueLayout.JAVA_INT, 4, offset)
        fieldSeg.set(ValueLayout.JAVA_INT, 8, length)
        
        val elementCount = if (metadata.contains("array_count")) {
          metadata.getLong("array_count").toInt
        } else {
          options.getOrDefault("array_count", "0").toInt
        }
        val elementLength = if (metadata.contains("element_length")) {
          metadata.getLong("element_length").toInt
        } else {
          options.getOrDefault("element_length", "0").toInt
        }
        
        val elementSeg = compileDataType(at.elementType, 0, elementLength, None, Metadata.empty, arena)
        
        fieldSeg.set(ValueLayout.ADDRESS, 32, elementSeg)
        fieldSeg.set(ValueLayout.JAVA_INT, 40, elementCount)

      case other =>
        throw new UnsupportedOperationException(s"Unsupported type $other for fixed-width parsing")
    }
    
    fieldSeg
  }

  /**
   * Compiles the main, header, and trailer schemas.
   */
  private def compileSchema(): Unit = {
    // Compile main blueprint
    blueprintSegment = compileDataType(schema, 0, 0, Some(originalSchema), Metadata.empty, arena)

    // Check and compile header blueprint
    val headerFieldIdx = schema.fieldNames.indexOf("header")
    if (headerFieldIdx >= 0 && schema.fields(headerFieldIdx).dataType.isInstanceOf[StructType]) {
      val headerField = schema.fields(headerFieldIdx)
      val headerSchema = headerField.dataType.asInstanceOf[StructType]
      val offset = if (headerField.metadata.contains("offset")) headerField.metadata.getLong("offset").toInt else 0
      val length = if (headerField.metadata.contains("length")) headerField.metadata.getLong("length").toInt else 0
      headerBlueprintSegment = compileDataType(headerSchema, offset, length, None, Metadata.empty, arena)
    }

    // Check and compile trailer blueprint
    val trailerFieldIdx = schema.fieldNames.indexOf("trailer")
    if (trailerFieldIdx >= 0 && schema.fields(trailerFieldIdx).dataType.isInstanceOf[StructType]) {
      val trailerField = schema.fields(trailerFieldIdx)
      val trailerSchema = trailerField.dataType.asInstanceOf[StructType]
      val offset = if (trailerField.metadata.contains("offset")) trailerField.metadata.getLong("offset").toInt else 0
      val length = if (trailerField.metadata.contains("length")) trailerField.metadata.getLong("length").toInt else 0
      trailerBlueprintSegment = compileDataType(trailerSchema, offset, length, None, Metadata.empty, arena)
    }
  }

  /**
   * Parses and structures configurations, including header/trailer column redirections
   * and record type indicators.
   */
  private def parseConfig(): Unit = {
    ioBufferSize = try {
      val raw = options.getOrDefault("io_buffer_size", "524288")
      val size = raw.toInt
      if (size <= 0) 524288 else size
    } catch {
      case _: NumberFormatException => 524288
    }

    val mode: Byte = options.getOrDefault("mode", "FAILFAST").toUpperCase match {
      case "FAILFAST"      => 0.toByte
      case "PERMISSIVE"    => 1.toByte
      case "DROPMALFORMED" => 2.toByte
      case _               => 0.toByte
    }
    val blankAsNull: Boolean = options.getOrDefault("blankasnull", "true").toBoolean
    val zeroNumericsAsNull: Boolean = options.getOrDefault("zeronumericsasnull", "false").toBoolean
    val encoding: Byte = options.getOrDefault("encoding", "UTF-8").toUpperCase match {
      case "UTF-8" | "UTF8" => 0.toByte
      case "US-ASCII" | "ASCII" => 1.toByte
      case "ISO-8859-1" | "ISO-8859-15" | "ISO88591" | "LATIN1" => 2.toByte
      case _ => 0.toByte
    }

    val nullGuardStr: String = options.getOrDefault("nullguard", "")
    val nullGuardPtr: MemorySegment = if (nullGuardStr.nonEmpty) {
      val bytes = nullGuardStr.getBytes("UTF-8")
      val seg = arena.allocate(ValueLayout.JAVA_BYTE.byteSize() * bytes.length, ValueLayout.JAVA_BYTE.byteAlignment())
      MemorySegment.copy(MemorySegment.ofArray(bytes), 0L, seg, 0L, bytes.length)
      seg
    } else {
      MemorySegment.NULL
    }
    val nullGuardLen: Long = if (nullGuardStr.nonEmpty) {
      nullGuardStr.getBytes("UTF-8").length.toLong
    } else {
      0L
    }

    val corruptColName: String = options.getOrDefault("columnnameofcorruptrecord", "_corrupt_record")
    val corruptFieldIdx: Int = schema.fieldNames.indexOf(corruptColName)
    val recordLength: Long = options.getOrDefault("recordlength", "0").toLong
    val skipHeaderLines: Int = options.getOrDefault("skipheaderlines", "0").toInt
    val skipTrailerLines: Int = options.getOrDefault("skiptrailerlines", "0").toInt

    val headerFieldIdx: Int = schema.fieldNames.indexOf("header")
    val trailerFieldIdx: Int = schema.fieldNames.indexOf("trailer")

    val recordTypeColName: String = options.getOrDefault("recordtypecolumn", "record_type")
    val recordTypeColIdx: Int = schema.fieldNames.indexOf(recordTypeColName)

    val headerIndicator: Byte = options.getOrDefault("headerindicator", "H").getBytes("UTF-8").headOption.getOrElse('H'.toByte)
    val trailerIndicator: Byte = options.getOrDefault("trailerindicator", "T").getBytes("UTF-8").headOption.getOrElse('T'.toByte)
    val dataIndicator: Byte = options.getOrDefault("dataindicator", "D").getBytes("UTF-8").headOption.getOrElse('D'.toByte)

    configSegment = arena.allocate(Layouts.EngineConfigLayout)
    configSegment.set(ValueLayout.JAVA_BYTE, 0, mode)
    configSegment.set(ValueLayout.JAVA_BOOLEAN, 1, blankAsNull)
    configSegment.set(ValueLayout.JAVA_BOOLEAN, 2, zeroNumericsAsNull)
    configSegment.set(ValueLayout.JAVA_BYTE, 3, encoding)
    configSegment.set(ValueLayout.ADDRESS, 8, nullGuardPtr)
    configSegment.set(ValueLayout.JAVA_LONG, 16, nullGuardLen)
    configSegment.set(ValueLayout.JAVA_INT, 24, corruptFieldIdx)
    configSegment.set(ValueLayout.JAVA_LONG, 32, recordLength)
    configSegment.set(ValueLayout.JAVA_INT, 40, skipHeaderLines)
    configSegment.set(ValueLayout.JAVA_INT, 44, skipTrailerLines)
    configSegment.set(ValueLayout.JAVA_INT, 48, headerFieldIdx)
    configSegment.set(ValueLayout.JAVA_INT, 52, trailerFieldIdx)
    configSegment.set(ValueLayout.JAVA_INT, 56, recordTypeColIdx)
    configSegment.set(ValueLayout.JAVA_BYTE, 60, headerIndicator)
    configSegment.set(ValueLayout.JAVA_BYTE, 61, trailerIndicator)
    configSegment.set(ValueLayout.JAVA_BYTE, 62, dataIndicator)
  }

  case class PushedFilter(
    fieldIdx: Int,
    typeCode: Byte,
    op: Byte,
    valInt: Int,
    valLong: Long,
    valStr: String
  )

  private def parsePushedFilters(): Array[PushedFilter] = {
    if (pushedFilters == null) return Array.empty
    
    pushedFilters.flatMap {
      case sources.EqualTo(attr, value) =>
        buildPushedFilter(attr, 0.toByte, value)
      case sources.LessThan(attr, value) =>
        buildPushedFilter(attr, 1.toByte, value)
      case sources.LessThanOrEqual(attr, value) =>
        buildPushedFilter(attr, 2.toByte, value)
      case sources.GreaterThan(attr, value) =>
        buildPushedFilter(attr, 3.toByte, value)
      case sources.GreaterThanOrEqual(attr, value) =>
        buildPushedFilter(attr, 4.toByte, value)
      case _ =>
        None
    }
  }

  private def buildPushedFilter(attr: String, op: Byte, value: Any): Option[PushedFilter] = {
    val fieldIdx = schema.fieldNames.indexOf(attr)
    if (fieldIdx < 0) return None
    
    val dataType = schema.fields(fieldIdx).dataType
    dataType match {
      case StringType =>
        Some(PushedFilter(fieldIdx, 0.toByte, op, 0, 0L, if (value != null) value.toString else ""))
      case IntegerType =>
        val intVal = value match {
          case n: Number => n.intValue()
          case s: String => s.toInt
          case _ => 0
        }
        Some(PushedFilter(fieldIdx, 1.toByte, op, intVal, 0L, null))
      case LongType =>
        val longVal = value match {
          case n: Number => n.longValue()
          case s: String => s.toLong
          case _ => 0L
        }
        Some(PushedFilter(fieldIdx, 2.toByte, op, 0, longVal, null))
      case _ =>
        None
    }
  }

  /**
   * Instantiates the native C parser engine and sets up direct memory mappings.
   */
  private def initializeNativeEngine(): Unit = {
    val poolCapacity: Int = try {
      val raw = options.getOrDefault("rb2_slots", "1024")
      val cap = raw.toLong
      if (cap <= 0 || cap > Int.MaxValue) {
        throw new IllegalArgumentException(s"Invalid 'rb2_slots' configuration: $cap. Must be between 1 and ${Int.MaxValue}.")
      }
      cap.toInt
    } catch {
      case _: NumberFormatException =>
        throw new IllegalArgumentException(s"Invalid 'rb2_slots' configuration: ${options.getOrDefault("rb2_slots", "")}. Must be a valid integer.")
      case e: IllegalArgumentException => throw e
    }

    val rb1Size: Long = try {
      val raw = options.getOrDefault("rb1_size", "65536")
      val size = raw.toLong
      if (size <= 0) {
        throw new IllegalArgumentException(s"Invalid 'rb1_size' configuration: $size. Must be positive.")
      }
      size
    } catch {
      case _: NumberFormatException =>
        throw new IllegalArgumentException(s"Invalid 'rb1_size' configuration: ${options.getOrDefault("rb1_size", "")}. Must be a valid long integer.")
      case e: IllegalArgumentException => throw e
    }

    val rb2Slots: Long = poolCapacity.toLong
    val delimiter: Byte = options
      .getOrDefault("linedelimiter", "\n")
      .getBytes("UTF-8")
      .headOption
      .getOrElse('\n'.toByte)

    val pushedFiltersList = parsePushedFilters()
    val filterCount = pushedFiltersList.length
    val filtersSegment = if (filterCount > 0) {
      val seg = arena.allocate(Layouts.FilterDefinitionLayout.byteSize() * filterCount, 8)
      for (i <- 0 until filterCount) {
        val f = pushedFiltersList(i)
        val offset = i * Layouts.FilterDefinitionLayout.byteSize()
        seg.set(ValueLayout.JAVA_INT, offset + 0, f.fieldIdx)
        seg.set(ValueLayout.JAVA_BYTE, offset + 4, f.typeCode)
        seg.set(ValueLayout.JAVA_BYTE, offset + 5, f.op)
        seg.set(ValueLayout.JAVA_INT, offset + 8, f.valInt)
        seg.set(ValueLayout.JAVA_LONG, offset + 16, f.valLong)
        
        if (f.valStr != null) {
          val bytes = f.valStr.getBytes("UTF-8")
          val strSeg = arena.allocate(ValueLayout.JAVA_BYTE.byteSize() * bytes.length, 1)
          MemorySegment.copy(MemorySegment.ofArray(bytes), 0L, strSeg, 0L, bytes.length)
          seg.set(ValueLayout.ADDRESS, offset + 24, strSeg)
          seg.set(ValueLayout.JAVA_INT, offset + 32, bytes.length)
        } else {
          seg.set(ValueLayout.ADDRESS, offset + 24, MemorySegment.NULL)
          seg.set(ValueLayout.JAVA_INT, offset + 32, 0)
        }
      }
      seg
    } else {
      MemorySegment.NULL
    }

    val requiredMemorySize = NativeLibLoader.fixate_get_required_memory_size
      .invoke(
        blueprintSegment,
        headerBlueprintSegment,
        trailerBlueprintSegment,
        configSegment,
        JInteger.valueOf(poolCapacity),
        JLong.valueOf(rb1Size.toLong),
        JLong.valueOf(rb2Slots.toLong),
        JInteger.valueOf(limit),
        JInteger.valueOf(filterCount),
        filtersSegment
      )
      .asInstanceOf[Long]

    val executorMemory = {
      val sparkMem = Option(org.apache.spark.SparkEnv.get)
        .flatMap(env => scala.util.Try(env.conf.getSizeAsBytes("spark.executor.memory")).toOption)
        .getOrElse(0L)
      if (sparkMem > 0) sparkMem else Runtime.getRuntime.maxMemory()
    }

    if (requiredMemorySize > executorMemory) {
      throw new IllegalArgumentException(
        s"Required off-heap memory for ring buffers ($requiredMemorySize bytes) " +
        s"exceeds the executor memory size ($executorMemory bytes). " +
        s"Please reduce 'rb1_size' or 'rb2_slots', or increase 'spark.executor.memory'."
      )
    }

    val nativeArenaSegment = arena.allocate(requiredMemorySize, 64)

    engineHandle = NativeLibLoader.fixate_initialize
      .invoke(
        blueprintSegment,
        headerBlueprintSegment,
        trailerBlueprintSegment,
        configSegment,
        JInteger.valueOf(poolCapacity),
        JLong.valueOf(rb1Size.toLong),
        JLong.valueOf(rb2Slots.toLong),
        JByte.valueOf(delimiter),
        nativeArenaSegment,
        JLong.valueOf(requiredMemorySize),
        JInteger.valueOf(limit),
        JInteger.valueOf(filterCount),
        filtersSegment
      )
      .asInstanceOf[MemorySegment]

    if (engineHandle == null || engineHandle.address() == 0) {
      throw new RuntimeException("Failed to initialize native Fixate engine instance")
    }

    val rb1RawAddr = NativeLibLoader.fixate_get_raw_buffer_address
      .invoke(engineHandle)
      .asInstanceOf[MemorySegment]
    val rb1HeaderSize = Layouts.RingBuffer1HeaderLayout.byteSize()
    val rb1Header = rb1RawAddr.reinterpret(rb1HeaderSize)
    rb1Capacity = rb1Header.get(ValueLayout.JAVA_LONG, 0)
    rb1Addr = rb1RawAddr.reinterpret(rb1HeaderSize + rb1Capacity)

    outSizeSegment = arena.allocate(ValueLayout.JAVA_INT)
    metricsSegment = arena.allocate(48, 8)
    colCyclesSegment = arena.allocate(fieldCount * 8, 8)
  }

  /**
   * Spawns Thread 1 as a background daemon thread that reads raw byte chunks 
   * from the target Hadoop FileSystem path and pushes them into Ring Buffer 1.
   */
  private def startBackgroundReader(): Unit = {
    val hadoopConf = serializableConf.value

    readerThread = new Thread(new Runnable {
      override def run(): Unit = {
        try {
          val fs = FileSystem.get(hadoopConf)
          val path = new Path(filePath)
          val inputStream = fs.open(path)
          
          val tempBuffer = new Array[Byte](ioBufferSize) // Configurable heap read buffer
          var fileEof = false
          
          val inputMetrics = if (taskContext != null) taskContext.taskMetrics().inputMetrics else null
          
          while (!fileEof && !destroyRequested) {
            val bytesRead = inputStream.read(tempBuffer)
            if (bytesRead == -1) {
              fileEof = true
            } else {
              if (inputMetrics != null) {
                org.apache.spark.sql.connector.read.fixate.InputMetricsAccessor.incBytesRead(inputMetrics, bytesRead)
              }
              pushChunksToRingBuffer(tempBuffer, bytesRead)
            }
          }
          inputStream.close()
        } catch {
          case _: InterruptedException => // normal shutdown
          case e: Exception => e.printStackTrace()
        } finally {
          signalEofToNative()
        }
      }
    })
    readerThread.setName(s"fixate-reader-$filePath")
    readerThread.setDaemon(true)
    readerThread.start()
  }

  /**
   * Pushes raw buffer chunks into Ring Buffer 1, applying backpressure 
   * by parking the thread if the ring buffer runs out of capacity.
   */
  private def pushChunksToRingBuffer(tempBuffer: Array[Byte], bytesRead: Int): Unit = {
    val rb1HeaderSize = Layouts.RingBuffer1HeaderLayout.byteSize()
    val rb1DataSegment = rb1Addr.asSlice(rb1HeaderSize, rb1Capacity)
    var bytesWritten = 0
    while (bytesWritten < bytesRead && !destroyRequested) {
      val writePtr = rb1Addr.get(ValueLayout.JAVA_LONG, 8)
      val readPtr = rb1Addr.get(ValueLayout.JAVA_LONG, 16)
      var space = rb1Capacity - (writePtr - readPtr)
      
      if (space == 0) {
        val startTime = System.nanoTime()
        val currentCount = rb1Addr.get(ValueLayout.JAVA_LONG, 32)
        rb1Addr.set(ValueLayout.JAVA_LONG, 32, currentCount + 1)
        
        while (space == 0 && !destroyRequested) {
          LockSupport.parkNanos(100000) // 100 microseconds
          val w = rb1Addr.get(ValueLayout.JAVA_LONG, 8)
          val r = rb1Addr.get(ValueLayout.JAVA_LONG, 16)
          space = rb1Capacity - (w - r)
        }
        
        val duration = System.nanoTime() - startTime
        val currentTime = rb1Addr.get(ValueLayout.JAVA_LONG, 40)
        rb1Addr.set(ValueLayout.JAVA_LONG, 40, currentTime + duration)
      }
      
      if (space > 0 && !destroyRequested) {
        val toWrite = Math.min(space, bytesRead - bytesWritten).toInt
        val writeIdx = (writePtr % rb1Capacity).toInt
        val firstPart = Math.min(toWrite, rb1Capacity.toInt - writeIdx)

        MemorySegment.copy(
          MemorySegment.ofArray(tempBuffer), bytesWritten,
          rb1DataSegment, writeIdx, firstPart
        )
        if (toWrite > firstPart) {
          MemorySegment.copy(
            MemorySegment.ofArray(tempBuffer), bytesWritten + firstPart,
            rb1DataSegment, 0, toWrite - firstPart
          )
        }
        
        rb1Addr.set(ValueLayout.JAVA_LONG, 8, writePtr + toWrite)
        VarHandle.fullFence()
        bytesWritten += toWrite
        
        NativeLibLoader.fixate_notify_pushed.invoke(engineHandle)
      }
    }
  }

  /**
   * Sends the end-of-file notification to the native engine.
   */
  private def signalEofToNative(): Unit = {
    try {
      NativeLibLoader.fixate_signal_eof.invoke(engineHandle)
    } catch {
      case _: Exception =>
    }
  }

  /**
   * Advances the reader to the next row, if available.
   * Performs a single synchronous downcall to native code.
   */
  override def next(): Boolean = {
    InputFileBlockHolderAccessor.set(filePath, 0L, -1L)
    
    val rowPtr = NativeLibLoader.fixate_next_row.invoke(engineHandle, outSizeSegment).asInstanceOf[MemorySegment]
    val rowSize = outSizeSegment.get(ValueLayout.JAVA_INT, 0L)
    
    if (rowSize < 0) {
      throw new SparkException("Fixate native parsing error: FAILFAST mode triggered.")
    } else if (rowSize == 0 || rowPtr == null || rowPtr.address() == 0) {
      false
    } else {
      val bytes = new Array[Byte](rowSize)
      val srcSeg = rowPtr.reinterpret(rowSize)
      MemorySegment.copy(srcSeg, ValueLayout.JAVA_BYTE, 0L, bytes, 0, rowSize)
      
      val sparkRow = new UnsafeRow(fieldCount)
      sparkRow.pointTo(bytes, rowSize)
      currentInternalRow = sparkRow
      recordsEmitted += 1
      true
    }
  }

  override def get(): InternalRow = {
    currentInternalRow
  }

  override def currentMetricsValues(): Array[CustomTaskMetric] = {
    val (rb1FullStalls, rb1FullStallTimeNs, rb2FullStalls, rb2FullStallTimeNs, rb2EmptyStalls, rb2EmptyStallTimeNs) =
      if (engineHandle != null && engineHandle.address() != 0) {
        try {
          NativeLibLoader.fixate_get_metrics.invoke(engineHandle, metricsSegment)
          (
            metricsSegment.get(ValueLayout.JAVA_LONG, 0),
            metricsSegment.get(ValueLayout.JAVA_LONG, 8),
            metricsSegment.get(ValueLayout.JAVA_LONG, 16),
            metricsSegment.get(ValueLayout.JAVA_LONG, 24),
            metricsSegment.get(ValueLayout.JAVA_LONG, 32),
            metricsSegment.get(ValueLayout.JAVA_LONG, 40)
          )
        } catch {
          case _: Throwable => (0L, 0L, 0L, 0L, 0L, 0L)
        }
      } else {
        (
          finalRb1FullStalls,
          finalRb1FullStallTimeNs,
          finalRb2FullStalls,
          finalRb2FullStallTimeNs,
          finalRb2EmptyStalls,
          finalRb2EmptyStallTimeNs
        )
      }
    Array(
      FixateTaskMetric("rb1_full_stalls_count", rb1FullStalls),
      FixateTaskMetric("rb1_full_stalls_time_ms", rb1FullStallTimeNs / 1000000L),
      FixateTaskMetric("rb2_full_stalls_count", rb2FullStalls),
      FixateTaskMetric("rb2_full_stalls_time_ms", rb2FullStallTimeNs / 1000000L),
      FixateTaskMetric("rb2_empty_stalls_count", rb2EmptyStalls),
      FixateTaskMetric("rb2_empty_stalls_time_ms", rb2EmptyStallTimeNs / 1000000L)
    )
  }

  /**
   * Frees all off-heap memory, interrupts background reading, and destroys the native engine.
   * This method is thread-safe and idempotent.
   */
  override def close(): Unit = synchronized {
    if (isClosed) return
    isClosed = true

    // Retrieve and print telemetry counters before closing the arena/engine
    if (engineHandle != null && engineHandle.address() != 0) {
      try {
        NativeLibLoader.fixate_get_metrics.invoke(engineHandle, metricsSegment)
        finalRb1FullStalls = metricsSegment.get(ValueLayout.JAVA_LONG, 0)
        finalRb1FullStallTimeNs = metricsSegment.get(ValueLayout.JAVA_LONG, 8)
        finalRb2FullStalls = metricsSegment.get(ValueLayout.JAVA_LONG, 16)
        finalRb2FullStallTimeNs = metricsSegment.get(ValueLayout.JAVA_LONG, 24)
        finalRb2EmptyStalls = metricsSegment.get(ValueLayout.JAVA_LONG, 32)
        finalRb2EmptyStallTimeNs = metricsSegment.get(ValueLayout.JAVA_LONG, 40)
      } catch {
        case _: Throwable =>
      }
      
      val rb1StallMs = finalRb1FullStallTimeNs / 1000000.0
      val rb2StallMs = finalRb2FullStallTimeNs / 1000000.0
      val rb2EmptyMs = finalRb2EmptyStallTimeNs / 1000000.0
      
      val rb1AvgStallMs = if (finalRb1FullStalls > 0) rb1StallMs / finalRb1FullStalls else 0.0
      val rb2AvgStallMs = if (finalRb2FullStalls > 0) rb2StallMs / finalRb2FullStalls else 0.0
      val rb2EmptyAvgMs = if (finalRb2EmptyStalls > 0) rb2EmptyMs / finalRb2EmptyStalls else 0.0
      
      val totalCompressedBytes = rb1Addr.get(ValueLayout.JAVA_LONG, 8)
      val totalEmittedRecords = recordsEmitted
      
      println(f"[Fixate Telemetry] Path: $filePath")
      println(f"  -> Total compressed bytes read               : $totalCompressedBytes")
      println(f"  -> Total records parsed and emitted           : $totalEmittedRecords")
      println(f"  -> Thread 1 (Scala Reader) RB1 Full Stalls   : $finalRb1FullStalls stalls, total stalled time = $rb1StallMs%.3f ms, avg stall time = $rb1AvgStallMs%.3f ms")
      println(f"  -> Thread 2 (Odin Parser) RB2 Full Stalls    : $finalRb2FullStalls stalls, total stalled time = $rb2StallMs%.3f ms, avg stall time = $rb2AvgStallMs%.3f ms")
      println(f"  -> Spark Executor Thread RB2 Empty Stalls    : $finalRb2EmptyStalls stalls, total stalled time = $rb2EmptyMs%.3f ms, avg stall time = $rb2EmptyAvgMs%.3f ms")

      if (colCyclesSegment != null) {
        try {
          NativeLibLoader.fixate_get_column_cycles.invoke(engineHandle, colCyclesSegment)
          val cycles = (0 until fieldCount).map { i =>
            val c = colCyclesSegment.get(ValueLayout.JAVA_LONG, i * 8L)
            (schema.fieldNames(i), c)
          }
          val parsedCycles = cycles.filter(_._2 > 0)
          if (parsedCycles.nonEmpty) {
            val totalCycles = parsedCycles.map(_._2).sum.toDouble
            val avgCycles = if (totalEmittedRecords > 0) totalCycles / totalEmittedRecords else 0.0
            
            println(f"  -> Column Performance Profiling Summary:")
            println(f"     [Average parse cycles: ${avgCycles.toLong}%,d cycles per row]")
            
            val sorted = parsedCycles.sortBy(-_._2) // Slowest first
            
            println(f"     - Worst 5 performing columns (Slowest):")
            sorted.take(5).foreach { case (name, colCycles) =>
              val colPct = (colCycles / totalCycles) * 100.0
              val colAvg = if (totalEmittedRecords > 0) colCycles.toDouble / totalEmittedRecords else 0.0
              println(f"       * $name%-20s: avg ${colAvg.toLong}%7d cycles ($colPct%5.2f%%)")
            }
            
            println(f"     - Top 5 performing columns (Fastest):")
            sorted.reverse.take(5).foreach { case (name, colCycles) =>
              val colPct = (colCycles / totalCycles) * 100.0
              val colAvg = if (totalEmittedRecords > 0) colCycles.toDouble / totalEmittedRecords else 0.0
              println(f"       * $name%-20s: avg ${colAvg.toLong}%7d cycles ($colPct%5.2f%%)")
            }
          }
        } catch {
          case _: Throwable =>
        }
      }
    }

    InputFileBlockHolderAccessor.unset()
    destroyRequested = true
    if (readerThread != null) {
      readerThread.interrupt()
      try {
        readerThread.join(2000)
      } catch {
        case _: Exception =>
      }
    }
    if (engineHandle != null && engineHandle.address() != 0) {
      try {
        NativeLibLoader.fixate_destroy.invoke(engineHandle)
      } catch {
        case _: Exception =>
      }
      engineHandle = MemorySegment.NULL
    }
    arena.close()
  }
}

case class FixateTaskMetric(metricName: String, metricValue: Long) extends CustomTaskMetric {
  override def name(): String = metricName
  override def value(): Long = metricValue
}
