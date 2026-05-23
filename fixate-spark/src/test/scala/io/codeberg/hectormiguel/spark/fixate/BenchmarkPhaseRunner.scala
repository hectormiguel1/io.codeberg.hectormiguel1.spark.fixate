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
      avgBaselineSec: Double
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
  def runPhase(
      phaseName: String,
      fixateDf: DataFrame,
      baselineDf: Option[DataFrame],
      numRuns: Int,
      spark: SparkSession,
      listener: BenchmarkMetricListener
  ): PhaseResult = {
    println(s"\n=== $phaseName ===")
    runFixateWarmup(fixateDf, spark, listener)
    val avgFixate = runFixateMeasurement(fixateDf, numRuns, spark, listener)
    val avgBaseline =
      baselineDf.map(runBaselineMeasurement(_, numRuns)).getOrElse(0.0)
    PhaseResult(avgFixate, avgBaseline)
  }

  private def runFixateWarmup(
      df: DataFrame,
      spark: SparkSession,
      listener: BenchmarkMetricListener
  ): Unit = {
    println("Warmup Fixate Panama...")
    listener.clear()
    df.foreach(_ => ())
    waitListenerBus(spark)
    listener.printFileProcessingStats()
  }

  private def runFixateMeasurement(
      df: DataFrame,
      numRuns: Int,
      spark: SparkSession,
      listener: BenchmarkMetricListener
  ): Double = {
    var totalFixate = 0.0
    // Comment: var used to accumulate total run times across runs.
    for (run <- 1 to numRuns) {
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

  private def runBaselineMeasurement(df: DataFrame, numRuns: Int): Double = {
    println("Warmup Naive Baseline...")
    df.foreach(_ => ())

    var totalBase = 0.0
    // Comment: var used to accumulate total baseline run times.
    for (run <- 1 to numRuns) {
      val startTime = System.nanoTime()
      df.foreach(_ => ())
      val endTime = System.nanoTime()
      val durationSec = (endTime - startTime) / 1e9
      totalBase += durationSec
      println(f"  Baseline Run $run: $durationSec%.3f seconds")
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
