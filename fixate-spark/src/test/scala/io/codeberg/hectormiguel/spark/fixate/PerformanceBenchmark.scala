package io.codeberg.hectormiguel.spark.fixate

import java.io.File
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.col

/** Main entry point for running Fixate fixed-width schema performance
  * benchmarks.
  *
  * Compares Fixate Panama (Native off-heap parsing) against a Naive Substring
  * slice-and-parse JVM baseline.
  *
  * ===Configuration System Properties===
  *   - Dbenchmark.size.gb: File size target in GB per file (default: 3)
  *   - Dbenchmark.run.baseline: Toggle substring baseline (default: true)
  *
  * ===Benchmarking Methodology===
  * The performance benchmark executes 4 distinct query execution phases to
  * evaluate parsing overhead, column projection, pipeline saturation, and query
  * evaluation speeds:
  *   1. Full Schema Count: Materializes and projects all 200 columns (heavy JVM
  *      heap alloc).
  *   2. Column Pruning: Materializes only 11 columns (selective field
  *      extraction).
  *   3. Limit Query: Early termination after reading 100,000 rows (minimal IO,
  *      early exit).
  *   4. Predicate Pushdown: Employs fast pushdown filtering inside Odin to
  *      avoid row generation.
  */
object PerformanceBenchmark {

  def main(args: Array[String]): Unit = {
    // Pre-load Hadoop ShutdownHookManager classes to prevent NoClassDefFoundError during JVM shutdown
    try {
      Class.forName("org.apache.hadoop.util.ShutdownHookManager")
      Class.forName("org.apache.hadoop.util.ShutdownHookManager$1")
      Class.forName("org.apache.hadoop.util.ShutdownHookManager$2")
      Class.forName(
        "org.apache.hadoop.util.ShutdownHookManager$ShutdownHookWithPriority"
      )
      Class.forName("org.apache.hadoop.security.UserGroupInformation")
      Class.forName("org.apache.hadoop.security.UserGroupInformation$RealUser")
    } catch {
      case _: Throwable => // Safe fallback to ignore any class loading / access linkage errors
    }

    println("==================================================")
    println("          FIXATE PERFORMANCE BENCHMARK            ")
    println("==================================================")

    val spark = SparkSession
      .builder()
      .appName("FixatePerformanceBenchmark")
      .master("local[*]")
      .config("spark.task.cpus", "2") // Utilize 2 threads per task
      .config("spark.hadoop.fs.automatic.close", "false")
      .getOrCreate()

    try {
      val benchmarkDir = new File("../benchmark_data")
      if (!benchmarkDir.exists()) {
        benchmarkDir.mkdirs()
      }

      val numFiles = 5
      val sizeGB = System.getProperty("benchmark.size.gb", "3").toDouble
      val targetSize = (sizeGB * 1024.0 * 1024.0 * 1024.0).toLong
      val runBaseline =
        System.getProperty("benchmark.run.baseline", "true").toBoolean

      println(
        s"Benchmark Target: $numFiles files, each >= $sizeGB GB, Schema: 200 Columns, Run Baseline: $runBaseline"
      )
      println(s"Benchmark Data Directory: ${benchmarkDir.getAbsolutePath}")

      val wideSchema = BenchmarkSchema.wideSchema

      // Generate wide records data if missing
      BenchmarkDataGenerator.generateFilesIfMissing(
        benchmarkDir,
        numFiles,
        sizeGB,
        targetSize
      )

      // Run Benchmark
      println("\n--- Starting Wide Schema Benchmark ---")

      // Estimate optimal memory and buffer configurations based on data shape (1,781 uncompressed row size)
      val recommendation = FixateMemoryEstimator.estimate(
        schema = wideSchema,
        avgUncompressedRecordLength = 1781,
        avgCompressionRatio = 0.35,
        targetGcPauseMs = 10,
        throughputRowsPerSec = 10_500_000
      )

      println(
        "\n--- Dynamic Buffer Configuration via FixateMemoryEstimator ---"
      )
      FixateMemoryEstimator.printReport(
        schema = wideSchema,
        avgUncompressedRecordLength = 1781,
        avgCompressionRatio = 0.35,
        targetGcPauseMs = 10,
        throughputRowsPerSec = 10_500_000
      )

      val dfs = (1 to numFiles).map { fileIdx =>
        val path =
          new File(benchmarkDir, s"benchmark_wide_$fileIdx.gz").getAbsolutePath
        spark.read
          .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
          .schema(wideSchema)
          .option("io_buffer_size", (2 * 1024 * 1024).toString)
          .load(path)
      }
      val readDf = dfs.reduce(_.union(_))

      // Show sample
      println("=== SAMPLE DATAFRAME ===")
      readDf.show(5, truncate = false)
      readDf.printSchema()

      val prunedColumns = Seq(
        "str_1",
        "str_2",
        "str_3",
        "str_4",
        "str_5",
        "int_1",
        "int_2",
        "int_3",
        "int_4",
        "int_5",
        "struct_1"
      )
      val fixatePrunedDf = readDf.select(prunedColumns.map(col): _*)

      val limitRows = 100000
      val fixateLimitDf = readDf.limit(limitRows)
      val fixateFilteredDf = readDf.filter("str_1 = 's_100_1'")

      // Configure baseline mapping if enabled
      val baselineDfOpt = if (runBaseline) {
        val df = BenchmarkBaseline.buildBaseline(
          spark,
          wideSchema,
          numFiles,
          benchmarkDir
        )
        Some(df)
      } else {
        None
      }

      val numRuns = 3

      // Phase 1: Full Schema Count
      val resFull = BenchmarkPhaseRunner.runPhase(
        "PHASE 1: FULL SCHEMA BENCHMARK",
        readDf,
        baselineDfOpt,
        numRuns
      )

      // Phase 2: Column Pruning
      val resPruned = BenchmarkPhaseRunner.runPhase(
        "PHASE 2: COLUMN PRUNING BENCHMARK",
        fixatePrunedDf,
        baselineDfOpt.map(_.select(prunedColumns.map(col): _*)),
        numRuns
      )

      // Phase 3: Limit Query
      val resLimit = BenchmarkPhaseRunner.runPhase(
        "PHASE 3: LIMIT QUERY BENCHMARK",
        fixateLimitDf,
        baselineDfOpt.map(_.limit(limitRows)),
        numRuns
      )

      // Phase 4: Predicate Pushdown
      val resFiltered = BenchmarkPhaseRunner.runPhase(
        "PHASE 4: PREDICATE PUSHDOWN BENCHMARK",
        fixateFilteredDf,
        baselineDfOpt.map(_.filter("str_1 = 's_100_1'")),
        numRuns
      )

      val exactBytes = (1 to numFiles)
        .map(i => new File(benchmarkDir, s"benchmark_wide_$i.gz").length())
        .sum

      println(
        f"\n================================================================="
      )
      println(
        f"              COMPREHENSIVE PERFORMANCE RESULTS                  "
      )
      println(
        f"================================================================="
      )
      println(
        f"Compressed File Footprint on Disk: ${exactBytes.toDouble / (1024 * 1024 * 1024)}%.3f GB"
      )
      println(
        f"-----------------------------------------------------------------"
      )
      println(f"PHASE 1: FULL SCHEMA COUNT (200 COLUMNS)")
      if (runBaseline) {
        println(
          f"  - Naive Substring Baseline: ${resFull.avgBaselineSec}%.3f seconds"
        )
        println(
          f"  - Fixate Panama (Native):   ${resFull.avgFixateSec}%.3f seconds"
        )
        println(
          f"  - Speedup Factor:           ${resFull.avgBaselineSec / resFull.avgFixateSec}%.2f x faster!"
        )
      } else {
        println(f"  - Naive Substring Baseline: DISABLED")
        println(
          f"  - Fixate Panama (Native):   ${resFull.avgFixateSec}%.3f seconds"
        )
      }
      println(
        f"-----------------------------------------------------------------"
      )
      println(f"PHASE 2: COLUMN PRUNING (11 COLUMNS SELECT)")
      if (runBaseline) {
        println(
          f"  - Naive Substring Baseline: ${resPruned.avgBaselineSec}%.3f seconds"
        )
        println(
          f"  - Fixate Panama (Native):   ${resPruned.avgFixateSec}%.3f seconds"
        )
        println(
          f"  - Speedup Factor:           ${resPruned.avgBaselineSec / resPruned.avgFixateSec}%.2f x faster!"
        )
      } else {
        println(f"  - Naive Substring Baseline: DISABLED")
        println(
          f"  - Fixate Panama (Native):   ${resPruned.avgFixateSec}%.3f seconds"
        )
      }
      println(
        f"-----------------------------------------------------------------"
      )
      println(f"PHASE 3: LIMIT QUERY ($limitRows%,d ROWS)")
      if (runBaseline) {
        println(
          f"  - Naive Substring Baseline: ${resLimit.avgBaselineSec}%.3f seconds"
        )
        println(
          f"  - Fixate Panama (Native):   ${resLimit.avgFixateSec}%.3f seconds"
        )
        println(
          f"  - Speedup Factor:           ${resLimit.avgBaselineSec / resLimit.avgFixateSec}%.2f x faster!"
        )
      } else {
        println(f"  - Naive Substring Baseline: DISABLED")
        println(
          f"  - Fixate Panama (Native):   ${resLimit.avgFixateSec}%.3f seconds"
        )
      }
      println(
        f"-----------------------------------------------------------------"
      )
      println(f"PHASE 4: PREDICATE PUSHDOWN (str_1 = 'str_100_1')")
      if (runBaseline) {
        println(
          f"  - Naive Substring Baseline: ${resFiltered.avgBaselineSec}%.3f seconds"
        )
        println(
          f"  - Fixate Panama (Native):   ${resFiltered.avgFixateSec}%.3f seconds"
        )
        println(
          f"  - Speedup Factor:           ${resFiltered.avgBaselineSec / resFiltered.avgFixateSec}%.2f x faster!"
        )
      } else {
        println(f"  - Naive Substring Baseline: DISABLED")
        println(
          f"  - Fixate Panama (Native):   ${resFiltered.avgFixateSec}%.3f seconds"
        )
      }
      println(
        f"================================================================="
      )

    } finally {
      spark.stop()
    }
  }
}
