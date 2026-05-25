package io.codeberg.hectormiguel.spark.fixate

import java.lang.{Byte => JByte, Integer => JInteger, Long => JLong}
import java.lang.foreign.{Arena, MemorySegment, ValueLayout}
import java.lang.invoke.VarHandle
import java.util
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

import io.codeberg.hectormiguel.spark.fixate.config._
import io.codeberg.hectormiguel.spark.fixate.compiler._
import io.codeberg.hectormiguel.spark.fixate.metric._
import io.codeberg.hectormiguel.spark.fixate.jni._

/**
 * Context parameters bundle for FixatePartitionReader constructor.
 */
case class FixateReaderContext(
    filePath: String,
    fileIndex: Int,
    fileSize: Long,
    originalSchema: StructType,
    schema: StructType,
    options: util.Map[String, String],
    serializableConf: SerializableConfiguration,
    limit: Int,
    program: FixatePredicateCompiler.PredicateProgram,
    aggSpec: Option[io.codeberg.hectormiguel.spark.fixate.compiler.FixateAggSpec] = None,
    uncompressedAcc: org.apache.spark.util.LongAccumulator = null,
    sampleFraction: Double = 0.0,
    sampleSeed: Long = 0L,
    partitionShortCircuit: Boolean = false
)

/**
 * A partition reader that bridges the Spark Catalyst engine and the native Odin fixed-width parser.
 *
 * @param ctx The reader context parameters bundle.
 */
class FixatePartitionReader(
    val ctx: FixateReaderContext
) extends PartitionReader[InternalRow] {

  import ctx._

  private val arena: Arena = Arena.ofShared()
  private var engineHandle: MemorySegment = MemorySegment.NULL
  private val writePtrHandle: VarHandle = Layouts.RingBuffer1HeaderLayout.varHandle(java.lang.foreign.MemoryLayout.PathElement.groupElement("write_ptr"))
  private val readPtrHandle: VarHandle = Layouts.RingBuffer1HeaderLayout.varHandle(java.lang.foreign.MemoryLayout.PathElement.groupElement("read_ptr"))
  private var currentInternalRow: InternalRow = _
  
  private var rb1Addr: MemorySegment = MemorySegment.NULL
  private var rb1Capacity: Long = 0
  private val maxBatch: Int = FixateConstants.MAX_BATCH_SIZE
  // Decode (local_buf) size: the buffer inflate decompresses into and the parser consumes
  // from. A small fixed size (decoupled from io_buffer_size) so it stays L2-resident — see
  // FixateConstants.DECODE_BUFFER_SIZE for the perf rationale (bigger only adds inflate cache
  // misses).
  private val decodeBufferSize: Long = FixateConstants.DECODE_BUFFER_SIZE
  private var rowPtrsSegment: MemorySegment = _
  private var rowSizesSegment: MemorySegment = _
  // The off-heap ptr/size arrays are bulk-copied into these reused JVM arrays once per
  // batch, so the per-row hot path indexes plain Java arrays (JIT-friendly, no Panama
  // scope/bounds checks) instead of a MemorySegment.get per field.
  private val rowAddrs: Array[Long] = new Array[Long](maxBatch)
  private val rowSizesArr: Array[Int] = new Array[Int](maxBatch)
  private var batchIdx: Int = 0
  private var batchSize: Int = 0
  private var metricsSegment: MemorySegment = _
  private var colCyclesSegment: MemorySegment = _

  private var blueprintSegment: MemorySegment = _
  private var headerBlueprintSegment: MemorySegment = MemorySegment.NULL
  private var trailerBlueprintSegment: MemorySegment = MemorySegment.NULL
  private var configSegment: MemorySegment = _

  // In aggregate-pushdown mode the engine parses the full data layout but emits one
  // partial-aggregate row per partition; output follows the partial schema while
  // parsing/record-typing follows the data schema.
  private val isAgg: Boolean = aggSpec.isDefined
  private val dataSchema: StructType = if (isAgg) originalSchema else schema
  private val outputSchema: StructType = aggSpec.map(_.partialSchema).getOrElse(schema)
  private val fieldCount: Int = outputSchema.fields.length
  private val reusableRow: UnsafeRow = new UnsafeRow(fieldCount)
  private var isClosed = false
  private val config = FixateReaderConfig.parse(options, dataSchema)
  private var recordsEmitted = 0L

  private var backgroundReader: FixateBackgroundReader = _
  private var telemetryLogger: FixateTelemetryLogger = _
  private var fsStats: org.apache.hadoop.fs.FileSystem.Statistics = _

  validateCompression()
  setupBlueprintsAndConfig()
  initializeNativeEngine()
  setupAggregates()
  startBackgroundReader()
  InputFileBlockHolderAccessor.set(filePath, 0L, -1L)
  initializeFileSystemStatistics()

  val taskContext = TaskContext.get()
  if (taskContext != null) {
    taskContext.addTaskCompletionListener[Unit](_ => close())
  }

  /**
   * Sets up blueprint schema segments and allocates the engine configuration structure.
   */
  private def setupBlueprintsAndConfig(): Unit = {
    // Normal reads compile the pruned layout against the original schema's offsets.
    // Aggregate mode parses the full data layout (its offsets feed the agg src offsets).
    val (layoutSchema, refSchema) = if (isAgg) (dataSchema, dataSchema) else (schema, originalSchema)
    val compiled = FixateSchemaCompiler.compileSchema(layoutSchema, refSchema, options, arena)
    blueprintSegment = compiled._1
    headerBlueprintSegment = compiled._2
    trailerBlueprintSegment = compiled._3

    val nullGuardPtr = if (config.nullGuardStr.nonEmpty) {
      val bytes = config.nullGuardStr.getBytes("UTF-8")
      val seg = arena.allocate(ValueLayout.JAVA_BYTE.byteSize() * bytes.length, ValueLayout.JAVA_BYTE.byteAlignment())
      MemorySegment.copy(MemorySegment.ofArray(bytes), 0L, seg, 0L, bytes.length)
      seg
    } else {
      MemorySegment.NULL
    }
    val nullGuardLen = if (config.nullGuardStr.nonEmpty) config.nullGuardStr.getBytes("UTF-8").length.toLong else 0L

    configSegment = arena.allocate(Layouts.EngineConfigLayout)
    configSegment.set(ValueLayout.JAVA_BYTE, 0, config.mode)
    configSegment.set(ValueLayout.JAVA_BOOLEAN, 1, config.blankAsNull)
    configSegment.set(ValueLayout.JAVA_BOOLEAN, 2, config.zeroNumericsAsNull)
    configSegment.set(ValueLayout.JAVA_BYTE, 3, config.encoding)
    configSegment.set(ValueLayout.JAVA_BYTE, 4, config.decimalRoundingMode)
    configSegment.set(ValueLayout.JAVA_BOOLEAN, 5, config.preTouchArena)
    configSegment.set(ValueLayout.JAVA_BOOLEAN, 6, config.compressed)
    configSegment.set(ValueLayout.ADDRESS, 8, nullGuardPtr)
    configSegment.set(ValueLayout.JAVA_LONG, 16, nullGuardLen)
    configSegment.set(ValueLayout.JAVA_INT, 24, config.corruptFieldIdx)
    configSegment.set(ValueLayout.JAVA_LONG, 32, config.recordLength)
    configSegment.set(ValueLayout.JAVA_INT, 40, config.skipHeaderLines)
    configSegment.set(ValueLayout.JAVA_INT, 44, config.skipTrailerLines)
    configSegment.set(ValueLayout.JAVA_INT, 48, config.headerFieldIdx)
    configSegment.set(ValueLayout.JAVA_INT, 52, config.trailerFieldIdx)
    configSegment.set(ValueLayout.JAVA_INT, 56, config.recordTypeColIdx)
    configSegment.set(ValueLayout.JAVA_BYTE, 60, config.headerIndicator)
    configSegment.set(ValueLayout.JAVA_BYTE, 61, config.trailerIndicator)
    configSegment.set(ValueLayout.JAVA_BYTE, 62, config.dataIndicator)
  }

  /**
   * Allocates an off-heap segment mapping pushed filters to native filter definitions.
   *
   * @param pushedFiltersList The parsed pushed filter sequence.
   * @param arena The Panama Arena.
   * @return A MemorySegment containing filter definitions.
   */
  private def allocateFiltersSegment(pushedFiltersList: Array[PushedFilter], arena: Arena): MemorySegment = {
    val filterCount = pushedFiltersList.length
    if (filterCount <= 0) return MemorySegment.NULL
    
    val seg = arena.allocate(Layouts.FilterDefinitionLayout.byteSize() * filterCount, 8)
    for (i <- 0 until filterCount) {
      val f = pushedFiltersList(i)
      val offset = i * Layouts.FilterDefinitionLayout.byteSize()
      seg.set(ValueLayout.JAVA_INT, offset + 0, f.fieldIdx)
      seg.set(ValueLayout.JAVA_BYTE, offset + 4, f.typeCode)
      seg.set(ValueLayout.JAVA_BYTE, offset + 5, f.op)
      // precision/scale (offsets 6,7) are used only by Decimal filters.
      seg.set(ValueLayout.JAVA_BYTE, offset + 6, f.precision)
      seg.set(ValueLayout.JAVA_BYTE, offset + 7, f.scale)
      seg.set(ValueLayout.JAVA_INT, offset + 8, f.valInt)
      seg.set(ValueLayout.JAVA_LONG, offset + 16, f.valLong)
      // Float/Double comparand overlays the val_long slot as an f64 (native reads it back as
      // the f64 bit pattern); Decimal carries its literal in val_str (written below).
      if (f.typeCode == FixateFieldType.Double || f.typeCode == FixateFieldType.Float) {
        seg.set(ValueLayout.JAVA_DOUBLE, offset + 16, f.valDouble)
      }

      // Gap #4: an In filter carries a raw binary value-set blob in valBytes (packed i64s for
      // numeric columns, length-prefixed strings for String columns) written verbatim to the
      // val_str_ptr/val_str_len slots; val_int holds the element count. All other filters carry
      // their (optional) operand as a UTF-8 string in valStr (StringStartsWith prefix, Decimal
      // literal, Date format, string comparand).
      val operandBytes: Array[Byte] =
        if (f.valBytes != null) f.valBytes
        else if (f.valStr != null) f.valStr.getBytes("UTF-8")
        else null
      if (operandBytes != null) {
        val strSeg = arena.allocate(ValueLayout.JAVA_BYTE.byteSize() * operandBytes.length, 1)
        MemorySegment.copy(MemorySegment.ofArray(operandBytes), 0L, strSeg, 0L, operandBytes.length)
        seg.set(ValueLayout.ADDRESS, offset + 24, strSeg)
        seg.set(ValueLayout.JAVA_INT, offset + 32, operandBytes.length)
      } else {
        seg.set(ValueLayout.ADDRESS, offset + 24, MemorySegment.NULL)
        seg.set(ValueLayout.JAVA_INT, offset + 32, 0)
      }
      // Self-describing source location (original-schema offsets) so the native filter
      // works even when the column is pruned from the output blueprint.
      seg.set(ValueLayout.JAVA_INT, offset + 36, f.srcOffset)
      seg.set(ValueLayout.JAVA_INT, offset + 40, f.srcLength)
    }
    seg
  }

  /**
   * Marshals the V2 predicate-tree nodes into an off-heap FilterNode[] segment for
   * fixate_set_predicate_nodes. Each node is 12 bytes: kind(u8) + pad(3) + child_a(i32) +
   * child_b(i32). The root is the last node (post-order materialization).
   */
  private def allocateNodesSegment(nodes: Array[FixatePredicateCompiler.CompiledNode], arena: Arena): MemorySegment = {
    val nodeSize = Layouts.FilterNodeLayout.byteSize()
    val seg = arena.allocate(nodeSize * nodes.length, 4)
    for (i <- nodes.indices) {
      val n = nodes(i)
      val off = i * nodeSize
      seg.set(ValueLayout.JAVA_BYTE, off + 0, n.kind)
      seg.set(ValueLayout.JAVA_INT, off + 4, n.childA)
      seg.set(ValueLayout.JAVA_INT, off + 8, n.childB)
    }
    seg
  }

  /**
   * Validates that the requested native parser memory footprint fits inside JVM limits.
   *
   * @param requiredMemorySize The estimated native memory requirement in bytes.
   */
  private def checkMemoryLimit(requiredMemorySize: Long): Unit = {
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
        s"Please reduce 'rb1_size', or increase 'spark.executor.memory'."
      )
    }
  }

  /**
   * Resolves the start address and capacity bounds of Ring Buffer 1.
   *
   * @param rb1RawAddr Address pointer returned by the native engine.
   */
  private def setupRingBuffer1(rb1RawAddr: MemorySegment): Unit = {
    val rb1HeaderSize = Layouts.RingBuffer1HeaderLayout.byteSize()
    val rb1Header = rb1RawAddr.reinterpret(rb1HeaderSize)
    rb1Capacity = rb1Header.get(ValueLayout.JAVA_LONG, 0)
    rb1Addr = rb1RawAddr.reinterpret(rb1HeaderSize + rb1Capacity)
  }

  /**
   * Invokes downcall to compute native memory sizing.
   *
   * @param filterCount Count of pushed filters.
   * @param filtersSegment The filter definition memory segment.
   * @return Required memory size in bytes.
   */
  private def getRequiredMemory(filterCount: Int, filtersSegment: MemorySegment): Long = {
    NativeLibLoader.fixate_get_required_memory_size.invoke(
      blueprintSegment, headerBlueprintSegment, trailerBlueprintSegment, configSegment,
      JLong.valueOf(config.rb1Size),
      JInteger.valueOf(limit), JInteger.valueOf(filterCount), filtersSegment,
      JLong.valueOf(decodeBufferSize)
    ).asInstanceOf[Long]
  }

  /**
   * Invokes downcall to initialize the native Odin engine.
   *
   * @param filterCount Count of pushed filters.
   * @param filtersSegment The filter definition memory segment.
   * @param nativeArenaSegment The allocated off-heap memory region segment.
   * @param requiredMemorySize Pre-calculated total memory size.
   * @return Pointer to initialized engine instance.
   */
  private def callFixateInitialize(filterCount: Int, filtersSegment: MemorySegment, nativeArenaSegment: MemorySegment, requiredMemorySize: Long): MemorySegment = {
    NativeLibLoader.fixate_initialize.invoke(
      blueprintSegment, headerBlueprintSegment, trailerBlueprintSegment, configSegment,
      JLong.valueOf(config.rb1Size),
      JByte.valueOf(config.lineDelimiter), nativeArenaSegment, JLong.valueOf(requiredMemorySize),
      JInteger.valueOf(limit), JInteger.valueOf(filterCount), filtersSegment,
      JLong.valueOf(decodeBufferSize)
    ).asInstanceOf[MemorySegment]
  }

  /**
   * Initializes the native parser engine downcall setup.
   */
  private def initializeNativeEngine(): Unit = {
    // The leaf comparisons were already compiled (against the ORIGINAL schema's byte offsets) by
    // FixatePredicateCompiler in FixateScan, so a filter on a pruned column still resolves; the
    // reader only marshals them. The parallel node tree (program.nodes) composes them with
    // AND/OR/NOT and is installed post-init via fixate_set_predicate_nodes.
    val leaves = program.leaves
    val filtersSegment = allocateFiltersSegment(leaves, arena)
    val reqMem = getRequiredMemory(leaves.length, filtersSegment)

    checkMemoryLimit(reqMem)

    val nativeArenaSegment = arena.allocate(reqMem, 64)
    engineHandle = callFixateInitialize(leaves.length, filtersSegment, nativeArenaSegment, reqMem)

    if (engineHandle == null || engineHandle.address() == 0) {
      throw new RuntimeException("Failed to initialize native Fixate engine instance")
    }

    // Install the V2 predicate tree (OR/AND/NOT). Empty ⇒ engine ANDs the leaves (flat parity).
    if (program.nodes.nonEmpty) {
      val nodesSegment = allocateNodesSegment(program.nodes, arena)
      NativeLibLoader.fixate_set_predicate_nodes.invoke(
        engineHandle, JInteger.valueOf(program.nodes.length), nodesSegment)
    }

    // Install pushed TABLESAMPLE (Proposal 01): the engine skips the field parse for the
    // ~(1-fraction) of rows it discards. 0 / out-of-range ⇒ no sampling.
    if (sampleFraction > 0.0 && sampleFraction < 1.0) {
      NativeLibLoader.fixate_set_sample.invoke(
        engineHandle, java.lang.Double.valueOf(sampleFraction), JLong.valueOf(sampleSeed))
    }

    // Partition short-circuit (Proposal 04): every pushed predicate is on a constant-per-file
    // column, so the engine can abort a non-matching file after its first record.
    if (partitionShortCircuit) {
      NativeLibLoader.fixate_set_partition_short_circuit.invoke(
        engineHandle, java.lang.Boolean.valueOf(true))
    }

    setupRingBuffer1(NativeLibLoader.fixate_get_raw_buffer_address.invoke(engineHandle).asInstanceOf[MemorySegment])
    rowPtrsSegment = arena.allocate(ValueLayout.JAVA_LONG.byteSize() * maxBatch, 8)
    rowSizesSegment = arena.allocate(ValueLayout.JAVA_INT.byteSize() * maxBatch, 4)
    metricsSegment = arena.allocate(48, 8)
    // fixate_get_column_cycles writes one u64 per BLUEPRINT (data-schema) column, which
    // in aggregate mode differs from the output (partial) schema. Size to the data schema
    // to avoid an off-heap buffer overflow, and report column cycles against it.
    val cycleColCount = dataSchema.fields.length
    colCyclesSegment = arena.allocate(cycleColCount.toLong * 8, 8)

    telemetryLogger = new FixateTelemetryLogger(
      filePath, engineHandle, metricsSegment, colCyclesSegment, dataSchema, cycleColCount, rb1Addr
    )

    // Log the optimization tier the native engine resolved for this host (SIMD level, build
    // profile, compression path, CPU features) so clients can see what's actually in effect.
    val capsSegment = arena.allocate(Layouts.EngineCapabilitiesLayout)
    telemetryLogger.logCapabilities(capsSegment)
  }

  /**
   * In aggregate-pushdown mode, encodes the aggregate definitions into an off-heap
   * 48-byte-per-entry array (matching the native FixateAggDef #packed layout) and
   * registers them with the engine, switching it into native aggregate mode. Any
   * per-column null sentinel is written to its own arena segment and referenced by
   * pointer, mirroring the blueprint's null_value handling.
   */
  private def setupAggregates(): Unit = {
    aggSpec.foreach { spec =>
      val n = spec.defs.length
      val seg = arena.allocate(48L * n, 8)
      for (i <- 0 until n) {
        val d = spec.defs(i)
        val base = i * 48L
        seg.set(ValueLayout.JAVA_BYTE, base + 0, d.op)
        seg.set(ValueLayout.JAVA_BYTE, base + 1, d.typeCode)
        seg.set(ValueLayout.JAVA_BYTE, base + 2, d.precision)
        seg.set(ValueLayout.JAVA_BYTE, base + 3, d.scale)
        seg.set(ValueLayout.JAVA_INT, base + 4, d.srcOffset)
        seg.set(ValueLayout.JAVA_INT, base + 8, d.srcLength)
        // Layout: null_value_len@12, null_value_ptr@16, format_len@24, _pad0@28,
        // format_ptr@32, _padding@40 (matches Odin FixateAggDef, 48 bytes). The arena
        // zero-inits, so the pad words at 28/40 are already 0.
        writeOptionalAggString(seg, base + 12, base + 16, d.nullValue) // null sentinel
        writeOptionalAggString(seg, base + 24, base + 32, d.format)    // Date/Timestamp format
      }
      NativeLibLoader.fixate_set_aggregates.invoke(engineHandle, JInteger.valueOf(n), seg)
    }
  }

  /** Writes an optional UTF-8 string into an arena segment and stores (len, ptr) at the
   * given offsets; writes (0, NULL) when absent. The bytes live in the reader arena, which
   * outlives the native engine, so the pointer copied into the agg def stays valid. */
  private def writeOptionalAggString(seg: MemorySegment, lenOff: Long, ptrOff: Long, s: Option[String]): Unit = {
    s.filter(_.nonEmpty) match {
      case Some(str) =>
        val bytes = str.getBytes("UTF-8")
        val strSeg = arena.allocate(bytes.length.toLong)
        MemorySegment.copy(bytes, 0, strSeg, ValueLayout.JAVA_BYTE, 0L, bytes.length)
        seg.set(ValueLayout.JAVA_INT, lenOff, bytes.length)
        seg.set(ValueLayout.ADDRESS, ptrOff, strSeg)
      case None =>
        seg.set(ValueLayout.JAVA_INT, lenOff, 0)
        seg.set(ValueLayout.ADDRESS, ptrOff, MemorySegment.NULL)
    }
  }

  /**
   * Spawns the background input reader.
   */
  private def startBackgroundReader(): Unit = {
    backgroundReader = new FixateBackgroundReader(
      filePath, serializableConf, config, TaskContext.get(), engineHandle,
      rb1Addr, rb1Capacity, writePtrHandle, readPtrHandle
    )
    backgroundReader.start()
  }

  /**
   * Advances the reader iterator to the next row.
   *
   * @return True if a row was parsed and is ready, false on EOF.
   */
  override def next(): Boolean = {
    if (batchIdx >= batchSize) {
      // Flush accumulated FS bytes-read once per batch refill rather than per row,
      // avoiding cross-thread synchronization on the hot row path.
      updateFileSystemBytesRead()
      var loaded = false
      while (!loaded) {
        val res = NativeLibLoader.fixate_next_rows.invoke(
          engineHandle, maxBatch, rowPtrsSegment, rowSizesSegment
        ).asInstanceOf[Int]
        if (res > 0) {
          batchSize = res
          batchIdx = 0
          // Bulk-copy the off-heap pointer/size arrays into the reused JVM arrays once.
          MemorySegment.copy(rowPtrsSegment, ValueLayout.JAVA_LONG, 0L, rowAddrs, 0, res)
          MemorySegment.copy(rowSizesSegment, ValueLayout.JAVA_INT, 0L, rowSizesArr, 0, res)
          loaded = true
        } else if (res == 0) {
          return false // EOF
        } else if (res == -2) {
          // Stalled, wait for data
          NativeLibLoader.fixate_wait_for_data.invoke(engineHandle)
        } else {
          throw new SparkException("Fixate native parsing error: FAILFAST mode triggered.")
        }
      }
    }
    
    val rowAddr = rowAddrs(batchIdx)
    val rowSize = rowSizesArr(batchIdx)

    reusableRow.pointTo(null, rowAddr, rowSize)
    currentInternalRow = reusableRow
    recordsEmitted += 1
    batchIdx += 1
    true
  }

  /**
   * Fails fast when the declared `compression` option contradicts the file's actual
   * content, instead of silently emitting garbage rows (treating gzip as plaintext) or
   * hitting a cryptic inflate error. Detection is by leading magic bytes. The native
   * engine only understands gzip/zlib; other recognized compressed formats (zstd, xz,
   * bzip2, lz4, snappy) are reported as unsupported with a clear message.
   */
  private def validateCompression(): Unit = {
    val pathObj = new org.apache.hadoop.fs.Path(filePath)
    val magic = new Array[Byte](8)
    var n = 0
    try {
      val in = pathObj.getFileSystem(serializableConf.value).open(pathObj)
      try {
        var r = 0
        while (n < magic.length && r != -1) {
          r = in.read(magic, n, magic.length - n)
          if (r != -1) n += r
        }
      } finally {
        in.close()
      }
    } catch {
      // Let the background reader surface the real I/O failure (missing file, perms, ...).
      case _: java.io.IOException => return
    }

    if (n <= 0) return // empty file: nothing to mis-decode either way

    // Strong, non-textual signatures only (safe in both directions). The 2-byte zlib
    // header is a weak heuristic that collides with numeric plaintext (e.g. "80..."),
    // so it is consulted only when the caller already asked for decompression.
    val detected = FixatePartitionReader.detectCompression(magic, n)
    val magicStr = (0 until math.min(n, 4)).map(i => f"0x${magic(i) & 0xff}%02x").mkString(" ")

    if (config.compressed) {
      detected match {
        case Some("gzip") => // engine inflates gzip directly
        case Some(other) =>
          throw new IllegalArgumentException(
            s"compression='gzip' was requested, but '$filePath' looks like '$other'-compressed data " +
            s"(leading bytes $magicStr). Fixate only supports gzip/zlib; recompress as gzip or use the appropriate reader."
          )
        case None =>
          if (!FixatePartitionReader.looksLikeZlib(magic, n)) {
            throw new IllegalArgumentException(
              s"compression='gzip' was requested, but '$filePath' does not look compressed " +
              s"(leading bytes $magicStr). Set compression='none' for plaintext."
            )
          } // else: a raw zlib stream, which the engine's inflate path handles.
      }
    } else {
      detected match {
        case Some("gzip") =>
          throw new IllegalArgumentException(
            s"'$filePath' is gzip-compressed (magic $magicStr) but compression='none' (the default). " +
            s"""Set .option("compression", "gzip") to decompress it."""
          )
        case Some(other) =>
          throw new IllegalArgumentException(
            s"'$filePath' looks like '$other'-compressed data (leading bytes $magicStr) but compression='none' " +
            s"(the default). Fixate only supports gzip/zlib, so '$other' input cannot be read directly."
          )
        case None => // plaintext, as declared (weak zlib heuristic intentionally ignored here)
      }
    }
  }

  private def initializeFileSystemStatistics(): Unit = {
    try {
      val pathObj = new org.apache.hadoop.fs.Path(filePath)
      val hadoopConf = serializableConf.value
      val fs = pathObj.getFileSystem(hadoopConf)
      fsStats = org.apache.hadoop.fs.FileSystem.getStatistics(pathObj.toUri.getScheme, fs.getClass)
    } catch {
      case _: Exception =>
    }
  }

  private def updateFileSystemBytesRead(): Unit = {
    if (fsStats != null && backgroundReader != null) {
      val delta = backgroundReader.getAndResetBytesRead()
      if (delta > 0) {
        fsStats.incrementBytesRead(delta)
      }
    }
  }

  /**
   * Returns the current row.
   *
   * @return The current Catalyst InternalRow.
   */
  override def get(): InternalRow = {
    currentInternalRow
  }

  /**
   * Gathers and returns the custom task metric telemetry values.
   *
   * @return An array of CustomTaskMetric.
   */
  override def currentMetricsValues(): Array[CustomTaskMetric] = {
    val counters = telemetryLogger.getTelemetryCounters
    Array(
      FixateTaskMetric("rb1_full_stalls_count", counters._1),
      FixateTaskMetric("rb1_full_stalls_time_ms", counters._2 / 1000000L),
      FixateTaskMetric("empty_stalls_count", counters._3),
      FixateTaskMetric("empty_stalls_time_ms", counters._4 / 1000000L),
      FixateTaskMetric("uncompressed_bytes_read", counters._5),
      FixateTaskMetric("splits_count", 1L),
      FixateTaskMetric("size_of_files", fileSize),
      FixateTaskMetric("file_index", fileIndex.toLong)
    )
  }

  /**
   * Closes the partition reader, joins background threads, and releases off-heap memory.
   */
  override def close(): Unit = synchronized {
    if (isClosed) return
    isClosed = true

    telemetryLogger.logTelemetry(recordsEmitted)
    // Publish this task's uncompressed (decompressed) byte count to the driver-side
    // accumulator. logTelemetry above refreshed finalUncompressedBytes from the live engine.
    if (ctx.uncompressedAcc != null) {
      ctx.uncompressedAcc.add(telemetryLogger.finalUncompressedBytes)
    }
    InputFileBlockHolderAccessor.unset()
    if (backgroundReader != null) {
      backgroundReader.stop()
    }
    // FIX-013: only free the shared arena once the reader thread has truly exited. If the
    // join timed out and the thread is still alive (e.g. stuck in a slow I/O read), freeing
    // now would be a use-after-free (it may still write RB1 / call the engine). Leak the
    // arena instead of crashing — it's reclaimed on JVM/task exit.
    if (backgroundReader != null && backgroundReader.isAlive) {
      System.err.println(
        "[fixate] background reader still alive at close(); leaking off-heap arena to avoid use-after-free")
      return
    }
    destroyNativeEngine()
    arena.close()
  }

  /**
   * Signals the native library to destroy the engine instance and free C-heap allocations.
   */
  private def destroyNativeEngine(): Unit = {
    if (engineHandle != null && engineHandle.address() != 0) {
      try {
        NativeLibLoader.fixate_destroy.invoke(engineHandle)
      } catch {
        case _: Exception =>
      }
      engineHandle = MemorySegment.NULL
    }
  }
}

object FixatePartitionReader {

  /**
   * Identifies common compressed-container formats from their leading magic bytes, used to
   * fail fast on a `compression` option that contradicts the file content. Only formats
   * with strong, non-textual signatures are reported here (so it never false-positives on
   * plaintext); the weak 2-byte zlib header is handled separately by [[looksLikeZlib]].
   *
   * @param magic Buffer holding the file's leading bytes.
   * @param n     Number of valid bytes in `magic` (the file may be shorter than requested).
   * @return The detected format name (e.g. "gzip", "zstd", "xz", "bzip2", "lz4", "snappy"),
   *         or None when the bytes do not match a known compressed container.
   */
  def detectCompression(magic: Array[Byte], n: Int): Option[String] = {
    def b(i: Int): Int = if (i < n) magic(i) & 0xff else -1
    if (b(0) == 0x1f && b(1) == 0x8b) Some("gzip")                                   // gzip
    else if (b(0) == 0x28 && b(1) == 0xb5 && b(2) == 0x2f && b(3) == 0xfd) Some("zstd") // zstandard frame
    else if (b(0) == 0x37 && b(1) == 0xa4 && b(2) == 0x30 && b(3) == 0xec) Some("zstd") // zstd dictionary
    else if (b(0) == 0xfd && b(1) == 0x37 && b(2) == 0x7a && b(3) == 0x58 && b(4) == 0x5a && b(5) == 0x00) Some("xz") // xz
    else if (b(0) == 0x42 && b(1) == 0x5a && b(2) == 0x68) Some("bzip2")             // bzip2 "BZh"
    else if (b(0) == 0x04 && b(1) == 0x22 && b(2) == 0x4d && b(3) == 0x18) Some("lz4") // lz4 frame
    else if (b(0) == 0xff && b(1) == 0x06 && b(2) == 0x00 && b(3) == 0x00) Some("snappy") // snappy framed stream id
    else None
  }

  /**
   * Heuristic for a raw zlib (RFC 1950) stream: deflate compression method with a header
   * whose 16-bit big-endian value is a multiple of 31. This collides with some numeric
   * plaintext, so callers must only use it when decompression was explicitly requested.
   */
  def looksLikeZlib(magic: Array[Byte], n: Int): Boolean = {
    if (n < 2) return false
    val b0 = magic(0) & 0xff
    val b1 = magic(1) & 0xff
    (b0 & 0x0f) == 0x08 && (((b0 << 8) | b1) % 31) == 0
  }
}
