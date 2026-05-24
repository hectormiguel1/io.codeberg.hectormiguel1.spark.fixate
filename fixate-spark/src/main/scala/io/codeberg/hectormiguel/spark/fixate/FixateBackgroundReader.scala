package io.codeberg.hectormiguel.spark.fixate

import java.lang.foreign.{MemorySegment, ValueLayout}
import java.lang.invoke.VarHandle
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.locks.LockSupport
import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.spark.TaskContext
import org.apache.spark.util.SerializableConfiguration
import io.codeberg.hectormiguel.spark.fixate.config.FixateReaderConfig
import io.codeberg.hectormiguel.spark.fixate.jni.NativeLibLoader

/**
 * Handles background I/O reading from Hadoop file system and pushing data to Ring Buffer 1.
 *
 * @param filePath Path of the file to read.
 * @param serializableConf Serializable Hadoop Configuration wrapper.
 * @param config Parsed reader configuration.
 * @param taskContext Spark TaskContext.
 * @param engineHandle Native engine handle segment.
 * @param rb1Addr Base address of Ring Buffer 1.
 * @param rb1Capacity Capacity in bytes of Ring Buffer 1.
 * @param writePtrHandle VarHandle for write pointer atomic access.
 * @param readPtrHandle VarHandle for read pointer atomic access.
 */
class FixateBackgroundReader(
    val filePath: String,
    val serializableConf: SerializableConfiguration,
    val config: FixateReaderConfig,
    val taskContext: TaskContext,
    val engineHandle: MemorySegment,
    val rb1Addr: MemorySegment,
    val rb1Capacity: Long,
    val writePtrHandle: VarHandle,
    val readPtrHandle: VarHandle
) {
  private var readerInputStream: org.apache.hadoop.fs.FSDataInputStream = _
  private var readerThread: Thread = _
  @volatile private var destroyRequested: Boolean = false
  private val totalBytesRead = new AtomicLong(0L)

  /**
   * Returns and atomically resets the counter of bytes read since the last call.
   * Lock-free so the per-batch consumer read does not contend with the reader thread.
   *
   * @return Number of bytes read.
   */
  def getAndResetBytesRead(): Long = totalBytesRead.getAndSet(0L)

  /**
   * Spawns and starts the background reader daemon thread.
   */
  def start(): Unit = {
    val hadoopConf = serializableConf.value

    readerThread = new Thread(new Runnable {
      override def run(): Unit = runReaderLoop(hadoopConf)
    })
    readerThread.setName(s"fixate-reader-$filePath")
    readerThread.setDaemon(true)
    readerThread.start()
  }

  /**
   * Interrupts and joins the background reader thread.
   */
  def stop(): Unit = {
    destroyRequested = true
    closeStream()
    if (readerThread != null) {
      readerThread.interrupt()
      try {
        readerThread.join(5000)
      } catch {
        case _: Exception =>
      }
    }
  }

  /** True if the reader thread is still running (e.g. stuck in a slow I/O read past the
   * stop() join timeout). The caller must NOT free the shared arena while this is true. */
  def isAlive: Boolean = readerThread != null && readerThread.isAlive

  private def closeStream(): Unit = {
    if (readerInputStream != null) {
      try {
        readerInputStream.close()
      } catch {
        case _: Exception =>
      }
    }
  }

  private def runReaderLoop(
      hadoopConf: org.apache.hadoop.conf.Configuration
  ): Unit = {
    try {
      val fs = FileSystem.get(hadoopConf)
      readerInputStream = fs.open(new Path(filePath))
      val tempBuffer = new Array[Byte](config.ioBufferSize)
      var fileEof = false

      while (!fileEof && !destroyRequested) {
        val stream = readerInputStream
        if (stream == null) {
          fileEof = true
        } else {
          val bytesRead = stream.read(tempBuffer)
          if (bytesRead == -1) {
            fileEof = true
          } else {
            // FIX-006: single source of truth for input bytes is FileSystem.Statistics.
            // FixatePartitionReader.updateFileSystemBytesRead drains totalBytesRead into
            // FileSystem.Statistics once per batch, and Spark derives the task's input-bytes
            // metric from FileSystem.Statistics. We intentionally do NOT also call
            // InputMetrics.incBytesRead here — doing both double-counted the same bytes
            // (~2x) in the Spark UI.
            totalBytesRead.addAndGet(bytesRead)
            pushChunksToRingBuffer(tempBuffer, bytesRead)
          }
        }
      }
    } catch {
      case _: InterruptedException =>
      case e: Exception => e.printStackTrace()
    } finally {
      signalEofToNative()
    }
  }

  private def handleRb1Full(writePtr: Long): Long = {
    val startTime = System.nanoTime()
    // FIX-007: the producer stall counters live in the RB1 header at offsets 136
    // (full_stalls_count) and 144 (full_stalls_time_ns) — matching the Odin
    // RingBuffer1Header struct and Layouts.RingBuffer1HeaderLayout. They were previously
    // written at 32/40, which lands inside _pad1 (16..64), so the counts the native
    // fixate_get_metrics reads (from full_stalls_count at 136) were never updated.
    val currentCount = rb1Addr.get(ValueLayout.JAVA_LONG, FixateBackgroundReader.RB1_FULL_STALLS_COUNT_OFFSET)
    rb1Addr.set(ValueLayout.JAVA_LONG, FixateBackgroundReader.RB1_FULL_STALLS_COUNT_OFFSET, currentCount + 1)

    var space = 0L
    while (space == 0 && !destroyRequested) {
      LockSupport.parkNanos(100000) // 100 microseconds
      val w = writePtrHandle.get(rb1Addr).asInstanceOf[Long]
      val r = readPtrHandle.getAcquire(rb1Addr).asInstanceOf[Long]
      space = rb1Capacity - (w - r)
    }

    val duration = System.nanoTime() - startTime
    val currentTime = rb1Addr.get(ValueLayout.JAVA_LONG, FixateBackgroundReader.RB1_FULL_STALLS_TIME_NS_OFFSET)
    rb1Addr.set(ValueLayout.JAVA_LONG, FixateBackgroundReader.RB1_FULL_STALLS_TIME_NS_OFFSET, currentTime + duration)
    space
  }

  private def writeToRb1(
      tempBuffer: Array[Byte],
      bytesWritten: Int,
      bytesRead: Int,
      writePtr: Long,
      space: Long,
      rb1DataSegment: MemorySegment
  ): Int = {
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
    
    writePtrHandle.setRelease(rb1Addr, writePtr + toWrite)
    toWrite
  }

  private def pushChunksToRingBuffer(tempBuffer: Array[Byte], bytesRead: Int): Unit = {
    val rb1HeaderSize = io.codeberg.hectormiguel.spark.fixate.jni.Layouts.RingBuffer1HeaderLayout.byteSize()
    val rb1DataSegment = rb1Addr.asSlice(rb1HeaderSize, rb1Capacity)
    var bytesWritten = 0
    while (bytesWritten < bytesRead && !destroyRequested) {
      val writePtr = writePtrHandle.get(rb1Addr).asInstanceOf[Long]
      val readPtr = readPtrHandle.getAcquire(rb1Addr).asInstanceOf[Long]
      var space = rb1Capacity - (writePtr - readPtr)
      
      if (space == 0) {
        space = handleRb1Full(writePtr)
      }
      
      if (space > 0 && !destroyRequested) {
        bytesWritten += writeToRb1(tempBuffer, bytesWritten, bytesRead, writePtr, space, rb1DataSegment)
        try {
          NativeLibLoader.fixate_notify_pushed.invoke(engineHandle)
        } catch {
          case _: Throwable =>
        }
      }
    }
  }

  private def signalEofToNative(): Unit = {
    try {
      NativeLibLoader.fixate_signal_eof.invoke(engineHandle)
    } catch {
      case _: Exception =>
    }
  }
}

object FixateBackgroundReader {
  // FIX-007: raw byte offsets of the producer stall counters within RB1's header, matching
  // the Odin RingBuffer1Header struct and Layouts.RingBuffer1HeaderLayout. full_stalls_count
  // sits at 136 and full_stalls_time_ns at 144 (after capacity@0, write_ptr@8, _pad1[48]@16,
  // read_ptr@64, _pad2[56]@72, eof@128, _padding@132).
  private val RB1_FULL_STALLS_COUNT_OFFSET: Long = 136L
  private val RB1_FULL_STALLS_TIME_NS_OFFSET: Long = 144L
}
