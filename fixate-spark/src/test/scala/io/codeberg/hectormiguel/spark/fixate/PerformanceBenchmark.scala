package io.codeberg.hectormiguel.spark.fixate

import java.io.File
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.{col, sum, count, lit, length, year}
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
      runBaseline2: Boolean,
      numFiles: Int,
      typeDir: File,
      flat: Boolean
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
    // Baseline 1 (naive substring .map) and Baseline 2 (optimized JVM parser) are toggled
    // independently, so a run can compare Fixate against either, both, or neither.
    val runBaseline =
      System.getProperty("benchmark.run.baseline", "true").toBoolean
    val runBaseline2 =
      System.getProperty("benchmark.run.baseline2", "false").toBoolean
    val numFiles = System.getProperty("benchmark.num.files", "5").toInt

    // Layout selects the record shape: "flat" (140 scalar columns, covering every flat
    // parse path) or "nested" (flat + 30 struct/array/array-of-struct columns). Files live
    // under <benchmarkDir>/<layout>/ so the two layouts coexist.
    val layout = System.getProperty("benchmark.layout", "nested").toLowerCase
    val flat = layout == "flat"
    val schema =
      if (flat) BenchmarkSchema.flatSchema else BenchmarkSchema.wideSchema
    val recordLen = if (flat) 1711 else 1951
    val typeDir = new File(benchmarkDir, layout)

    println(
      s"Benchmark Target: $numFiles files, each >= $sizeGB GB, Layout: $layout (${schema.fields.length} columns), " +
        s"Baseline1 (naive): $runBaseline, Baseline2 (optimized JVM): $runBaseline2"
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
    val baseline2DfOpt = if (runBaseline2) {
      Some(BenchmarkBaseline2.buildBaseline(spark, schema, typeDir, flat))
    } else {
      None
    }

    executeBenchmark(
      readDf,
      baselineDfOpt,
      baseline2DfOpt,
      BenchmarkContext(spark, listener, runBaseline, runBaseline2, numFiles, typeDir, flat)
    )
  }

  private def loadFixateDataframes(
      spark: SparkSession,
      typeDir: File,
      schema: org.apache.spark.sql.types.StructType
  ): DataFrame = {
    val path = new File(typeDir, "benchmark_*.gz").getAbsolutePath
    // RB1 (compressed-input ring) and the reader's IO chunk are tunable for the benchmark.
    // Default RB1 = 16 MB (8x the IO chunk) — keeps the inflate consumer fed and cuts the
    // wrap-around copy / producer-stall frequency. io_buffer_size default 4 MB.
    val rb1Size = System.getProperty("benchmark.rb1.size", (16 * 1024 * 1024).toString)
    val ioBufSize = System.getProperty("benchmark.io.buffer", (4 * 1024 * 1024).toString)
    val readDf = spark.read
      .format("io.codeberg.hectormiguel.spark.fixate.FixateDataSource")
      .option("compression", "gzip")
      .schema(schema)
      .option("io_buffer_size", ioBufSize)
      .option("rb1_size", rb1Size)
      .load(path)
    println("=== SAMPLE DATAFRAME ===")
    readDf.show(5, truncate = false)
    readDf.printSchema()
    readDf
  }

  private def executeBenchmark(
      readDf: DataFrame,
      baselineDfOpt: Option[DataFrame],
      baseline2DfOpt: Option[DataFrame],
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

    // (id, label, op). Each phase is a single query op applied identically to the Fixate
    // source and to whichever baselines are enabled. DataFrames are rebuilt per run via
    // thunks (see runPhase: defeats shuffle-output reuse for the aggregate phases). The
    // baselines parse the full record once into a DataFrame (as a typical pipeline does)
    // and run each query on it — no per-query hand-tuned column pruning, the realistic
    // real-world comparison.
    val phases: Seq[(Int, String, DataFrame => DataFrame)] =
      Seq(
        (1, s"PHASE 1: FULL SCHEMA ($colCount COLUMNS)", (df: DataFrame) => df),
        (2, "PHASE 2: COLUMN PRUNING (11 COLUMNS SELECT)",
          (df: DataFrame) => df.select(prunedColumns.map(col): _*)),
        (3, "PHASE 3: LIMIT QUERY (100,000 ROWS)",
          (df: DataFrame) => df.limit(100000)),
        // str_1 cycles through strval_0..strval_9, so this matches ~10% of rows — a real
        // selective string-predicate pushdown (not the all-matching no-op it used to be).
        (4, "PHASE 4: PREDICATE PUSHDOWN (str_1 = 'strval_3', ~10% selective)",
          (df: DataFrame) => df.filter("str_1 = 'strval_3'")),
        (5, "PHASE 5: COUNT(*) AGGREGATE",
          (df: DataFrame) => df.agg(countAgg.head, countAgg.tail: _*)),
        (6, "PHASE 6: SUM AGGREGATE (7 NUMERIC COLUMNS)",
          (df: DataFrame) => df.agg(sumExprs.head, sumExprs.tail: _*)),
        // int_1 = rowIdx+1 (ascending, unique per row) -> int_1 < 500000 is selective.
        (7, "PHASE 7: PROJECTION + PREDICATE (4 cols, int_1 < 500000)",
          (df: DataFrame) => df.select("str_1", "str_2", "int_1", "int_2").filter(col("int_1") < 500000)),
        (8, "PHASE 8: FILTER + SUM AGGREGATE (sum(int_2) where int_1 < 500000)",
          (df: DataFrame) => df.filter(col("int_1") < 500000).agg(sum(col("int_2")))),
        (9, "PHASE 9: SELECTIVE PREDICATE (int_1 < 500000)",
          (df: DataFrame) => df.filter(col("int_1") < 500000)),
        (10, "PHASE 10: FILTER ON PRUNED COLUMN (select str_1,str_2 where int_1 < 500000)",
          (df: DataFrame) => df.select("str_1", "str_2").filter(col("int_1") < 500000)),
        // --- V2 pushdown additions (Proposals 00/01) — exercise the new native filter ops ---
        // Phase 11: OR composition — V1 could not push this; V2 evaluates the tree natively in
        // one pass. int_1/int_2 are ascending-unique, so this is selective.
        (11, "PHASE 11: OR PREDICATE (int_1 < 500000 OR int_2 > 9500000)",
          (df: DataFrame) => df.filter(col("int_1") < 500000 || col("int_2") > 9500000)),
        // Phase 12: CHAR_LENGTH function-call filter — a memrchr on the field, no String build.
        (12, "PHASE 12: length(str_1) >= 7 (CHAR_LENGTH pushdown)",
          (df: DataFrame) => df.filter(length(col("str_1")) >= 7)),
        // Phase 13: year(date_1) date-part filter — a 4-byte memcmp instead of a date parse.
        (13, "PHASE 13: year(date_1) = 2020 (Extract date-part pushdown)",
          (df: DataFrame) => df.filter(year(col("date_1")) === 2020)),
        // Phase 14: TABLESAMPLE — the engine skips the field parse for ~90% of rows.
        (14, "PHASE 14: TABLESAMPLE 10% (parse-skip)",
          (df: DataFrame) => df.sample(withReplacement = false, fraction = 0.1, seed = 42L))
      )

    // -Dbenchmark.phases=5,6 runs a subset (e.g. to perf-profile the aggregate
    // phases in isolation). Default: all phases.
    val selected = System
      .getProperty("benchmark.phases", "1,2,3,4,5,6,7,8,9,10,11,12,13,14")
      .split(",")
      .map(_.trim)
      .filter(_.nonEmpty)
      .map(_.toInt)
      .toSet

    // Measurement iterations per phase (-Dbenchmark.runs, default 3) — bump it for tighter
    // averages when the per-run variance matters.
    val numRuns = System.getProperty("benchmark.runs", "3").toInt

    val results = phases.filter(p => selected.contains(p._1)).map {
      case (_, label, op) =>
        (
          label,
          BenchmarkPhaseRunner.runPhase(
            label,
            () => op(readDf),
            () => baselineDfOpt.map(op),
            () => baseline2DfOpt.map(op),
            numRuns,
            ctx.spark,
            ctx.listener
          )
        )
    }

    val exactBytes = (1 to ctx.numFiles)
      .map(i => new File(ctx.typeDir, s"benchmark_$i.gz").length())
      .sum
    printComprehensiveResults(exactBytes, ctx.runBaseline, ctx.runBaseline2, results)
  }

  private def printComprehensiveResults(
      exactBytes: Long,
      runBaseline: Boolean,
      runBaseline2: Boolean,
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
      printPhaseReport(label, runBaseline, runBaseline2, res)
    }
    println(
      f"================================================================="
    )
  }

  private def printPhaseReport(
      phaseName: String,
      runBaseline: Boolean,
      runBaseline2: Boolean,
      res: PhaseResult
  ): Unit = {
    println(phaseName)
    if (runBaseline) {
      println(f"  - Baseline 1 (Naive Substring):  ${res.avgBaselineSec}%.3f seconds")
    }
    if (runBaseline2) {
      println(f"  - Baseline 2 (Optimized JVM):    ${res.avgBaseline2Sec}%.3f seconds")
    }
    println(f"  - Fixate Panama (Native):        ${res.avgFixateSec}%.3f seconds")
    if (runBaseline) {
      println(f"  - Speedup vs Baseline 1:         ${res.avgBaselineSec / res.avgFixateSec}%.2f x faster!")
    }
    if (runBaseline2) {
      println(f"  - Speedup vs Baseline 2:         ${res.avgBaseline2Sec / res.avgFixateSec}%.2f x faster!")
    }
    println(
      f"-----------------------------------------------------------------"
    )
  }
}
