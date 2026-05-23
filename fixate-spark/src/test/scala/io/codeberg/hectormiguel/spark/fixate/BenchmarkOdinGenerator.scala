package io.codeberg.hectormiguel.spark.fixate

import java.io.File
import scala.concurrent.{Await, Future, ExecutionContext}
import java.util.concurrent.Executors
import scala.concurrent.duration.Duration

/** Helper to spawn native Odin data generator processes in parallel.
 *
 * Runs the compiled `fixate_generator` binary directly, allowing for parallel,
 * high-performance file generation that bypasses the JVM entirely.
 */
object BenchmarkOdinGenerator {

  /** Generates benchmark data files in parallel using the Odin generator.
   *
   * @param benchmarkDir The directory where files will be written.
   * @param numFiles The number of files to generate.
   * @param sizeGB Target size of each file in gigabytes (for logging).
   * @param targetSize Target size of each file in bytes.
   */
  def generateFilesIfMissing(
      baseDir: File,
      layoutType: String,
      flat: Boolean,
      numFiles: Int,
      sizeGB: Double,
      targetSize: Long
  ): Unit = {
    val generatorBin = findGeneratorBinary()
    val typeDir = new File(baseDir, layoutType)
    typeDir.mkdirs()
    val executor = Executors.newFixedThreadPool(numFiles)
    implicit val ec: ExecutionContext = ExecutionContext.fromExecutor(executor)

    val futures = (1 to numFiles).map { fileIdx =>
      Future {
        val file = new File(typeDir, s"benchmark_$fileIdx.gz")
        if (!file.exists()) {
          println(s"Generating $file ($layoutType) using Odin generator (target size >= $sizeGB GB)...")
          runOdinGenerator(generatorBin, file.getAbsolutePath, targetSize, flat)
          val sizeInGB = file.length().toDouble / (1024 * 1024 * 1024)
          println(f"Finished generating $file. Final size: $sizeInGB%.3f GB")
        } else {
          val sizeInGB = file.length().toDouble / (1024 * 1024 * 1024)
          println(f"Found existing cached benchmark file: $file ($sizeInGB%.3f GB)")
        }
      }
    }

    Await.result(Future.sequence(futures), Duration.Inf)
    executor.shutdown()
  }

  /** Resolves the location of the compiled `fixate_generator` binary.
   *
   * @return A File pointing to the binary.
   */
  private def findGeneratorBinary(): File = {
    val paths = Seq(
      new File("../fixate-core/fixate_generator"),
      new File("./fixate-core/fixate_generator")
    )
    paths.find(_.exists()).getOrElse {
      throw new RuntimeException(
        "Could not find fixate_generator binary. Please build it first using 'make build-native'"
      )
    }
  }

  /** Spawns a single `fixate_generator` process.
   *
   * @param generatorBin The generator binary File.
   * @param outputPath Output path for the generated compressed file.
   * @param targetSizeBytes Target file size in bytes.
   */
  private def runOdinGenerator(
      generatorBin: File,
      outputPath: String,
      targetSizeBytes: Long,
      flat: Boolean
  ): Unit = {
    val baseArgs = Seq(generatorBin.getAbsolutePath, outputPath, targetSizeBytes.toString)
    val args = if (flat) baseArgs :+ "flat" else baseArgs
    val pb = new java.lang.ProcessBuilder(args: _*)
    pb.inheritIO()
    val process = pb.start()
    val exitCode = process.waitFor()
    if (exitCode != 0) {
      throw new RuntimeException(s"Odin generator failed with exit code $exitCode")
    }
  }
}
