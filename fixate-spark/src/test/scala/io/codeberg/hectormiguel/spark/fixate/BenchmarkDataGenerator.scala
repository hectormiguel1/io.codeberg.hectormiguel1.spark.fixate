package io.codeberg.hectormiguel.spark.fixate

import java.io.{BufferedOutputStream, File, FileOutputStream, StringWriter, Writer}
import java.util.zip.{Deflater, GZIPOutputStream}
import scala.concurrent.{Await, Future, ExecutionContext}
import java.util.concurrent.Executors
import scala.concurrent.duration.Duration

object BenchmarkDataGenerator {

  /**
   * Generates benchmark wide schema data files in parallel if they are not already present or sized correctly.
   */
  def generateFilesIfMissing(
      benchmarkDir: File,
      numFiles: Int,
      sizeGB: Double,
      targetSize: Long
  ): Unit = {
    val executor = Executors.newFixedThreadPool(numFiles)
    implicit val ec: ExecutionContext = ExecutionContext.fromExecutor(executor)

    val futures = (1 to numFiles).map { fileIdx =>
      Future {
        val file = new File(benchmarkDir, s"benchmark_wide_$fileIdx.gz")
        if (!file.exists()) {
          println(s"Generating $file (target size >= $sizeGB GB)...")
          
          val blockSize = 50000
          val fos = new BufferedOutputStream(new FileOutputStream(file), 4 * 1024 * 1024) // 4MB buffer
          val gzos = new GZIPOutputStream(fos) {
            `def`.setLevel(Deflater.BEST_COMPRESSION)
          }
          val osw = new java.io.OutputStreamWriter(gzos, "UTF-8")
          val bw = new java.io.BufferedWriter(osw, 1024 * 1024) // 1MB buffer
          val buf = new Array[Char](64)

          var rowsWritten = 0L
          var fileFinished = false

          while (!fileFinished) {
            var r = 1
            while (r <= blockSize) {
              val globalRow = (rowsWritten + r).toInt
              var j = 1
              while (j <= 90) {
                writeStrCol(globalRow, j, bw, buf)
                j += 1
              }
              j = 1
              while (j <= 90) {
                writeIntCol(globalRow + j, bw, buf)
                j += 1
              }
              j = 1
              while (j <= 5) {
                writeStructCol(globalRow, j, bw, buf)
                j += 1
              }
              j = 1
              while (j <= 5) {
                writeArrayCol(globalRow, bw, buf)
                j += 1
              }
              j = 1
              while (j <= 10) {
                writeArrayStructCol(globalRow, bw, buf)
                j += 1
              }
              bw.write('\n')
              r += 1
            }
            rowsWritten += blockSize

            bw.flush()
            gzos.flush()
            fos.flush()

            val currentSize = file.length()
            if (currentSize >= targetSize) {
              fileFinished = true
            }

            if (rowsWritten % 2000000 == 0) {
              val currentSizeGB = currentSize.toDouble / (1024 * 1024 * 1024)
              println(f"File $fileIdx progress: $currentSizeGB%.3f GB written ($rowsWritten rows)...")
            }
          }
          bw.close()
          osw.close()
          gzos.close()
          fos.close()
          println(f"Finished generating $file. Final size: ${file.length().toDouble / (1024 * 1024 * 1024)}%.3f GB")
        } else {
          println(f"Found existing cached benchmark file: $file (${file.length().toDouble / (1024 * 1024 * 1024)}%.3f GB)")
        }
      }
    }

    Await.result(Future.sequence(futures), Duration.Inf)
    executor.shutdown()
  }

  private def writeStrCol(i: Int, j: Int, writer: Writer, buf: Array[Char]): Unit = {
    buf(0) = 's'
    buf(1) = '_'
    var temp = i
    var lenI = 0
    while (temp > 0) {
      buf(15 - lenI) = ('0' + (temp % 10)).toChar
      temp /= 10
      lenI += 1
    }
    var p = 0
    while (p < lenI) {
      buf(2 + p) = buf(16 - lenI + p)
      p += 1
    }
    val idxUnderscore = 2 + lenI
    buf(idxUnderscore) = '_'
    temp = j
    var lenJ = 0
    while (temp > 0) {
      buf(31 - lenJ) = ('0' + (temp % 10)).toChar
      temp /= 10
      lenJ += 1
    }
    p = 0
    while (p < lenJ) {
      buf(idxUnderscore + 1 + p) = buf(32 - lenJ + p)
      p += 1
    }
    val totalLen = idxUnderscore + 1 + lenJ
    if (totalLen >= 10) {
      writer.write(buf, 0, 10)
    } else {
      writer.write(buf, 0, totalLen)
      var pad = totalLen
      while (pad < 10) {
        writer.write(' ')
        pad += 1
      }
    }
  }

  private def writeIntCol(valToFormat: Int, writer: Writer, buf: Array[Char]): Unit = {
    var temp = valToFormat
    var len = 0
    while (temp > 0 && len < 8) {
      buf(7 - len) = ('0' + (temp % 10)).toChar
      temp /= 10
      len += 1
    }
    while (len < 8) {
      buf(7 - len) = '0'
      len += 1
    }
    writer.write(buf, 0, 8)
  }

  private def writeStructCol(i: Int, j: Int, writer: Writer, buf: Array[Char]): Unit = {
    buf(0) = 'u'
    buf(1) = 's'
    buf(2) = 'r'
    buf(3) = ('0' + j).toChar
    buf(4) = ' '
    val age = i % 100
    buf(5) = '0'
    buf(6) = ('0' + (age / 10)).toChar
    buf(7) = ('0' + (age % 10)).toChar
    writer.write(buf, 0, 8)
  }

  private def writeArrayCol(i: Int, writer: Writer, buf: Array[Char]): Unit = {
    var elem = 1
    var idx = 0
    while (elem <= 4) {
      val raw = (i + elem) % 100
      buf(idx) = ('0' + (raw / 10)).toChar
      buf(idx + 1) = ('0' + (raw % 10)).toChar
      idx += 2
      elem += 1
    }
    writer.write(buf, 0, 8)
  }

  private def writeArrayStructCol(i: Int, writer: Writer, buf: Array[Char]): Unit = {
    var elem = 1
    var idx = 0
    while (elem <= 2) {
      val raw = (i + elem) % 100
      buf(idx) = ('0' + (raw / 10)).toChar
      buf(idx + 1) = ('0' + (raw % 10)).toChar
      buf(idx + 2) = 'c'
      buf(idx + 3) = ('0' + elem).toChar
      idx += 4
      elem += 1
    }
    writer.write(buf, 0, 8)
  }
}
