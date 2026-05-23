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
    val inputMetrics = if (taskContext != null) taskContext.taskMetrics().inputMetrics else null
    
    readerThread = new Thread(new Runnable {
      override def run(): Unit = runReaderLoop(hadoopConf, inputMetrics)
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
      hadoopConf: org.apache.hadoop.conf.Configuration,
      inputMetrics: org.apache.spark.executor.InputMetrics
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
            totalBytesRead.addAndGet(bytesRead)
            if (inputMetrics != null) {
              org.apache.spark.sql.connector.read.fixate.InputMetricsAccessor.incBytesRead(inputMetrics, bytesRead)
            }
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
    val currentCount = rb1Addr.get(ValueLayout.JAVA_LONG, 32)
    rb1Addr.set(ValueLayout.JAVA_LONG, 32, currentCount + 1)
    
    var space = 0L
    while (space == 0 && !destroyRequested) {
      LockSupport.parkNanos(100000) // 100 microseconds
      val w = writePtrHandle.get(rb1Addr).asInstanceOf[Long]
      val r = readPtrHandle.getAcquire(rb1Addr).asInstanceOf[Long]
      space = rb1Capacity - (w - r)
    }
    
    val duration = System.nanoTime() - startTime
    val currentTime = rb1Addr.get(ValueLayout.JAVA_LONG, 40)
    rb1Addr.set(ValueLayout.JAVA_LONG, 40, currentTime + duration)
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
