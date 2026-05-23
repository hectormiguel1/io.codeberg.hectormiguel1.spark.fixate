package io.codeberg.hectormiguel.spark.fixate

import java.io.File
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.{col, sum, count, lit}
import io.codeberg.hectormiguel.spark.fixate.jni._
import BenchmarkPhaseRunner.PhaseResult

/** Main entry point for running Fixate fixed-width schema performance
  * benchmarks.
  *
  * Compares Fixate Panama (Native off-heap parsing) against a Naive Substring
  * slice-and-parse JVM baseline.
  */
object PerformanceBenchmark {

  private case class BenchmarkContext(
      spark: SparkSession,
      listener: BenchmarkMetricListener,
      runBaseline: Boolean,
      numFiles: Int,
      typeDir: File,
      flat: Boolean,
      dataSchema: org.apache.spark.sql.types.StructType
  )

  def main(args: Array[String]): Unit = {
    preloadHadoopClasses()

    println("==================================================")
    println("          FIXATE PERFORMANCE BENCHMARK            ")
    println("==================================================")

    val spark = buildSparkSession()
    val listener = new BenchmarkMetricListener()
    spark.sparkContext.addSparkListener(listener)

    try {
      runBenchmark(spark, listener)
    } finally {
      spark.stop()
    }
  }

  private def preloadHadoopClasses(): Unit = {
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
      case _: Throwable =>
    }
  }

  private def buildSparkSession(): SparkSession = {
    SparkSession
      .builder()
      .appName("FixatePerformanceBenchmark")
      .master("local[*]")
      .config("spark.task.cpus", "1")
      .config("spark.hadoop.fs.automatic.close", "false")
      // Strip background machinery so wall-clock reflects scan+parse, not Spark overhead.
      .config(
        "spark.ui.enabled",
        "false"
      ) // no Jetty web UI / SQLAppStatusListener
      .config(
        "spark.ui.showConsoleProgress",
        "false"
      ) // no stderr progress bars
      .config("spark.eventLog.enabled", "false") // no event-log writes
      .config(
        "spark.sql.adaptive.enabled",
        "false"
      ) // no AQE planning hooks (no shuffles here)
      .config(
        "spark.dynamicAllocation.enabled",
        "false"
      ) // irrelevant in local mode
      .config("spark.driver.host", "localhost") // skip hostname/DNS resolution
      .config("spark.driver.bindAddress", "127.0.0.1")
      .config(
        "spark.sql.shuffle.partitions",
        "1"
      ) // count/foreach do no shuffle
      .getOrCreate()
  }

  private def runBenchmark(
      spark: SparkSession,
      listener: BenchmarkMetricListener
  ): Unit = {
    val benchmarkDir = new File("../benchmark_data")
    if (!benchmarkDir.exists()) {
      benchmarkDir.mkdirs()
    }

    val sizeGB = System.getProperty("benchmark.size.gb", "0.5").toDouble
    val targetSize = (sizeGB * 1024.0 * 1024.0 * 1024.0).toLong
    val runBaseline =
      System.getProperty("benchmark.run.baseline", "true").toBoolean
    val numFiles = System.getProperty("benchmark.num.files", "5").toInt

    // Layout selects the record shape: "flat" (110 scalar columns) or "nested"
    // (flat + 30 struct/array/array-of-struct columns). Files live under
    // <benchmarkDir>/<layout>/ so the two layouts coexist.
    val layout = System.getProperty("benchmark.layout", "nested").toLowerCase
    val flat = layout == "flat"
    val schema =
      if (flat) BenchmarkSchema.flatSchema else BenchmarkSchema.wideSchema
    val recordLen = if (flat) 1151 else 1391
    val typeDir = new File(benchmarkDir, layout)

    println(
      s"Benchmark Target: $numFiles files, each >= $sizeGB GB, Layout: $layout (${schema.fields.length} columns), Run Baseline: $runBaseline"
    )
    BenchmarkOdinGenerator.generateFilesIfMissing(
      benchmarkDir,
      layout,
      flat,
      numFiles,
      sizeGB,
      targetSize
    )

    println(s"\n--- Starting $layout Schema Benchmark ---")
    FixateMemoryEstimator.printReport(schema, recordLen, 0.35, 10, 10500000)

    val readDf = loadFixateDataframes(spark, typeDir, schema)
    val baselineDfOpt = if (runBaseline) {
      Some(BenchmarkBaseline.buildBaseline(spark, schema, typeDir, flat))
    } else {
      None
    }

    executeBenchmark(
      readDf,
      baselineDfOpt,
      BenchmarkContext(spark, listener, runBaseline, numFiles, typeDir, flat, schema)
    )
  }

  private def loadFixateDataframes(
      spark: SparkSession,
      typeDir: File,
      schema: org.apache.spark.sql.types.StructType
  ): DataFrame = {
    val path = new File(typeDir, "benchmark_*.gz").getAbsolutePath
    val readDf = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .schema(schema)
      .option("io_buffer_size", (2 * 1024 * 1024).toString)
      .load(path)
    println("=== SAMPLE DATAFRAME ===")
    readDf.show(5, truncate = false)
    readDf.printSchema()
    readDf
  }

  private def executeBenchmark(
      readDf: DataFrame,
      baselineDfOpt: Option[DataFrame],
      ctx: BenchmarkContext
  ): Unit = {
    // 11 columns; the wide layout swaps in a nested struct column, the flat layout
    // uses an extra scalar so both exercise an 11-column projection.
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
      if (ctx.flat) "long_1" else "struct_1"
    )
    // count(*) references no columns -> the scan prunes to an empty required schema,
    // isolating pure row-iteration cost from field parsing.
    val countAgg = Seq(count(lit(1)))
    // sum over a mix of int/long/decimal columns -> column-pruned numeric parse + hash aggregate.
    val sumCols =
      Seq("int_1", "int_2", "int_3", "long_1", "long_2", "dec_1", "dec_2")
    val sumExprs = sumCols.map(c => sum(col(c)))
    val colCount = readDf.schema.fields.length

    // Fair naive baseline for column-reduced queries: parse ONLY the referenced
    // columns (a hand-written parser wouldn't materialize all 110 fields to keep a few).
    def proj(cols: String*): Option[DataFrame] =
      if (ctx.runBaseline)
        Some(BenchmarkBaseline.projectedBaseline(ctx.spark, ctx.dataSchema, cols, ctx.typeDir))
      else None

    // (id, label, mkFixateDf, mkBaselineDf). DataFrames are thunks rebuilt per run
    // (see runPhase: defeats shuffle-output reuse for the aggregate phases).
    // Phases 1/3/4/9 keep the full-parse baseline (they reference all columns);
    // 2/5/6/7/8/10 use a column-aware baseline that only parses what they touch.
    val phases: Seq[(Int, String, () => DataFrame, () => Option[DataFrame])] =
      Seq(
        (
          1,
          s"PHASE 1: FULL SCHEMA ($colCount COLUMNS)",
          () => readDf,
          () => baselineDfOpt
        ),
        (
          2,
          "PHASE 2: COLUMN PRUNING (11 COLUMNS SELECT)",
          () => readDf.select(prunedColumns.map(col): _*),
          () => proj(prunedColumns: _*)
        ),
        (
          3,
          "PHASE 3: LIMIT QUERY (100,000 ROWS)",
          () => readDf.limit(100000),
          () => baselineDfOpt.map(_.limit(100000))
        ),
        (
          4,
          "PHASE 4: PREDICATE PUSHDOWN (str_1 = 'str_val')",
          () => readDf.filter("str_1 = 'str_val'"),
          () => baselineDfOpt.map(_.filter("str_1 = 'str_val'"))
        ),
        (
          5,
          "PHASE 5: COUNT(*) AGGREGATE",
          () => readDf.agg(countAgg.head, countAgg.tail: _*),
          () =>
            if (ctx.runBaseline)
              Some(BenchmarkBaseline.lineCountBaseline(ctx.spark, ctx.typeDir).agg(countAgg.head, countAgg.tail: _*))
            else None
        ),
        (
          6,
          "PHASE 6: SUM AGGREGATE (7 NUMERIC COLUMNS)",
          () => readDf.agg(sumExprs.head, sumExprs.tail: _*),
          () => proj(sumCols: _*).map(_.agg(sumExprs.head, sumExprs.tail: _*))
        ),
        // int_1 = rowIdx+1 (ascending, unique per row) -> int_1 < 500000 is selective.
        (
          7,
          "PHASE 7: PROJECTION + PREDICATE (4 cols, int_1 < 500000)",
          () => readDf.select("str_1", "str_2", "int_1", "int_2").filter(col("int_1") < 500000),
          () => proj("str_1", "str_2", "int_1", "int_2").map(_.filter(col("int_1") < 500000))
        ),
        (
          8,
          "PHASE 8: FILTER + SUM AGGREGATE (sum(int_2) where int_1 < 500000)",
          () => readDf.filter(col("int_1") < 500000).agg(sum(col("int_2"))),
          () => proj("int_1", "int_2").map(_.filter(col("int_1") < 500000).agg(sum(col("int_2"))))
        ),
        (
          9,
          "PHASE 9: SELECTIVE PREDICATE (int_1 < 500000)",
          () => readDf.filter(col("int_1") < 500000),
          () => baselineDfOpt.map(_.filter(col("int_1") < 500000))
        ),
        (
          10,
          "PHASE 10: FILTER ON PRUNED COLUMN (select str_1,str_2 where int_1 < 500000)",
          () => readDf.select("str_1", "str_2").filter(col("int_1") < 500000),
          () => proj("str_1", "str_2", "int_1").map(_.filter(col("int_1") < 500000).select("str_1", "str_2"))
        )
      )

    // -Dbenchmark.phases=5,6 runs a subset (e.g. to perf-profile the aggregate
    // phases in isolation). Default: all phases.
    val selected = System
      .getProperty("benchmark.phases", "1,2,3,4,5,6,7,8,9,10")
      .split(",")
      .map(_.trim)
      .filter(_.nonEmpty)
      .map(_.toInt)
      .toSet

    val results = phases.filter(p => selected.contains(p._1)).map {
      case (_, label, mkFixate, mkBaseline) =>
        (
          label,
          BenchmarkPhaseRunner.runPhase(
            label,
            mkFixate,
            mkBaseline,
            3,
            ctx.spark,
            ctx.listener
          )
        )
    }

    val exactBytes = (1 to ctx.numFiles)
      .map(i => new File(ctx.typeDir, s"benchmark_$i.gz").length())
      .sum
    printComprehensiveResults(exactBytes, ctx.runBaseline, results)
  }

  private def printComprehensiveResults(
      exactBytes: Long,
      runBaseline: Boolean,
      results: Seq[(String, PhaseResult)]
  ): Unit = {
    val sizeGB = exactBytes.toDouble / (1024 * 1024 * 1024)
    println(
      f"\n================================================================="
    )
    println(
      f"              COMPREHENSIVE PERFORMANCE RESULTS                  "
    )
    println(
      f"================================================================="
    )
    println(f"Compressed File Footprint on Disk: $sizeGB%.3f GB")
    println(
      f"-----------------------------------------------------------------"
    )
    results.foreach { case (label, res) =>
      printPhaseReport(label, runBaseline, res)
    }
    println(
      f"================================================================="
    )
  }

  private def printPhaseReport(
      phaseName: String,
      runBaseline: Boolean,
      res: PhaseResult
  ): Unit = {
    println(phaseName)
    if (runBaseline) {
      println(
        f"  - Naive Substring Baseline: ${res.avgBaselineSec}%.3f seconds"
      )
      println(f"  - Fixate Panama (Native):   ${res.avgFixateSec}%.3f seconds")
      println(
        f"  - Speedup Factor:           ${res.avgBaselineSec / res.avgFixateSec}%.2f x faster!"
      )
    } else {
      println(f"  - Naive Substring Baseline: DISABLED")
      println(f"  - Fixate Panama (Native):   ${res.avgFixateSec}%.3f seconds")
    }
    println(
      f"-----------------------------------------------------------------"
    )
  }
}
