package io.codeberg.hectormiguel.spark.fixate

import org.apache.spark.sql.{DataFrame, SparkSession}

/** BenchmarkPhaseRunner handles execution, timing, and backpressure metric
  * extraction for individual benchmark query phases.
  *
  * Uses a custom SparkListener to aggregate accurate metrics per run.
  */
object BenchmarkPhaseRunner {

  case class PhaseResult(
      avgFixateSec: Double,
      avgBaselineSec: Double,
      avgBaseline2Sec: Double = 0.0
  )

  /** Executes a benchmark phase comparing Fixate Panama against a baseline.
    *
    * @param phaseName
    *   Name of the benchmarking phase.
    * @param fixateDf
    *   DataFrame loaded via Fixate native data source.
    * @param baselineDf
    *   Optional DataFrame representing the Naive Substring baseline.
    * @param numRuns
    *   Number of measurement iterations to run.
    * @param spark
    *   SparkSession instance.
    * @param listener
    *   Metric listener instance.
    * @return
    *   A PhaseResult containing the calculated averages.
    */
  // DataFrames are supplied as thunks rebuilt per run. Aggregations introduce a
  // shuffle exchange whose map output Spark reuses across actions when the same
  // DataFrame object is reused, which would make measured runs skip the scan and
  // report bogus (near-zero) times. Rebuilding the plan each run defeats that reuse
  // so every iteration performs a real scan + aggregate.
  def runPhase(
      phaseName: String,
      mkFixateDf: () => DataFrame,
      mkBaselineDf: () => Option[DataFrame],
      mkBaseline2Df: () => Option[DataFrame],
      numRuns: Int,
      spark: SparkSession,
      listener: BenchmarkMetricListener
  ): PhaseResult = {
    println(s"\n=== $phaseName ===")
    runFixateWarmup(mkFixateDf, spark, listener)
    val avgFixate = runFixateMeasurement(mkFixateDf, numRuns, spark, listener)
    val avgBaseline =
      if (mkBaselineDf().isDefined) runBaselineMeasurement(mkBaselineDf, numRuns, "Baseline 1 (Naive)") else 0.0
    val avgBaseline2 =
      if (mkBaseline2Df().isDefined) runBaselineMeasurement(mkBaseline2Df, numRuns, "Baseline 2 (Optimized JVM)") else 0.0
    PhaseResult(avgFixate, avgBaseline, avgBaseline2)
  }

  private def runFixateWarmup(
      mkDf: () => DataFrame,
      spark: SparkSession,
      listener: BenchmarkMetricListener
  ): Unit = {
    println("Warmup Fixate Panama...")
    val df = mkDf()
    // Log the physical plan so pushdowns (PushedAggregation / PushedFilters / pruned
    // columns) are visible for each phase.
    println("  [Physical Plan]")
    println(df.queryExecution.explainString(org.apache.spark.sql.execution.ExplainMode.fromString("simple")))
    listener.clear()
    df.foreach(_ => ())
    waitListenerBus(spark)
    listener.printFileProcessingStats()
  }

  private def runFixateMeasurement(
      mkDf: () => DataFrame,
      numRuns: Int,
      spark: SparkSession,
      listener: BenchmarkMetricListener
  ): Double = {
    var totalFixate = 0.0
    // Comment: var used to accumulate total run times across runs.
    for (run <- 1 to numRuns) {
      val df = mkDf()
      listener.clear()
      val startTime = System.nanoTime()
      df.foreach(_ => ())
      val endTime = System.nanoTime()
      waitListenerBus(spark)
      val durationSec = (endTime - startTime) / 1e9
      totalFixate += durationSec
      println(f"  Fixate Panama Run $run: $durationSec%.3f seconds")
      listener.printFileProcessingStats()
    }
    totalFixate / numRuns
  }

  private def runBaselineMeasurement(mkDf: () => Option[DataFrame], numRuns: Int, label: String): Double = {
    println(s"Warmup $label...")
    mkDf().foreach(_.foreach(_ => ()))

    var totalBase = 0.0
    // Comment: var used to accumulate total baseline run times.
    for (run <- 1 to numRuns) {
      val df = mkDf().get
      val startTime = System.nanoTime()
      df.foreach(_ => ())
      val endTime = System.nanoTime()
      val durationSec = (endTime - startTime) / 1e9
      totalBase += durationSec
      println(f"  $label Run $run: $durationSec%.3f seconds")
    }
    totalBase / numRuns
  }

  private def waitListenerBus(spark: SparkSession): Unit = {
    try {
      val sc = spark.sparkContext
      val method = sc.getClass.getMethod("listenerBus")
      val bus = method.invoke(sc)
      val waitMethod = bus.getClass.getMethod("waitUntilEmpty", classOf[Long])
      waitMethod.invoke(bus, java.lang.Long.valueOf(10000L))
    } catch {
      case _: Throwable => Thread.sleep(200)
    }
  }
}
