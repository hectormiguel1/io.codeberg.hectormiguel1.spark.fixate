package io.codeberg.hectormiguel.spark.fixate

import org.apache.spark.sql.DataFrame

/**
 * BenchmarkPhaseRunner handles execution, timing, and backpressure metric
 * extraction for individual benchmark query phases.
 *
 * It avoids copy-pasting phase execution logic by providing a single runner
 * that triggers Spark actions, measures wall-clock durations, and aggregates
 * custom Task metrics from the executed Spark physical plans.
 */
object BenchmarkPhaseRunner {

  case class PhaseResult(
      avgFixateSec: Double,
      avgBaselineSec: Double
  )

  /**
   * Executes a benchmark phase comparing Fixate Panama against a baseline (if enabled).
   *
   * @param phaseName Name of the benchmarking phase (e.g. "PHASE 1: FULL SCHEMA")
   * @param fixateDf DataFrame loaded via Fixate native data source
   * @param baselineDf Optional DataFrame representing the Naive Substring baseline
   * @param numRuns Number of measurement iterations to run after warmup
   * @return A PhaseResult containing the calculated averages
   */
  def runPhase(
      phaseName: String,
      fixateDf: DataFrame,
      baselineDf: Option[DataFrame],
      numRuns: Int
  ): PhaseResult = {
    println(s"\n=== $phaseName ===")

    // 1. Warmup Fixate
    println("Warmup Fixate Panama...")
    fixateDf.foreach(_ => ())
    printBackpressureStats(fixateDf)

    // 2. Measure Fixate
    var totalFixate = 0.0
    for (run <- 1 to numRuns) {
      val startTime = System.nanoTime()
      fixateDf.foreach(_ => ())
      val endTime = System.nanoTime()
      val durationSec = (endTime - startTime) / 1e9
      totalFixate += durationSec
      println(f"  Fixate Panama Run $run: $durationSec%.3f seconds")
      printBackpressureStats(fixateDf)
    }
    val avgFixate = totalFixate / numRuns

    // 3. Warmup & Measure Baseline (if present)
    var avgBaseline = 0.0
    baselineDf.foreach { df =>
      println("Warmup Naive Baseline...")
      df.foreach(_ => ())

      var totalBase = 0.0
      for (run <- 1 to numRuns) {
        val startTime = System.nanoTime()
        df.foreach(_ => ())
        val endTime = System.nanoTime()
        val durationSec = (endTime - startTime) / 1e9
        totalBase += durationSec
        println(f"  Baseline Run $run: $durationSec%.3f seconds")
      }
      avgBaseline = totalBase / numRuns
    }

    PhaseResult(avgFixate, avgBaseline)
  }

  /**
   * Extracts and prints custom off-heap ring buffer backpressure statistics
   * from the Spark executed physical plan.
   *
   * @param df DataFrame containing the executed Spark physical plan
   */
  def printBackpressureStats(df: DataFrame): Unit = {
    try {
      val plan = df.queryExecution.executedPlan
      val targetMetricNames = Seq(
        "rb1_full_stalls_count",
        "rb1_full_stalls_time_ms",
        "rb2_full_stalls_count",
        "rb2_full_stalls_time_ms",
        "rb2_empty_stalls_count",
        "rb2_empty_stalls_time_ms"
      )

      var aggregated = Map.empty[String, Long]

      def collectMetrics(p: org.apache.spark.sql.execution.SparkPlan): Unit = {
        p.metrics.foreach { case (name, metric) =>
          if (targetMetricNames.contains(name)) {
            aggregated += (name -> (aggregated.getOrElse(name, 0L) + metric.value))
          }
        }
        p.children.foreach(collectMetrics)
      }
      collectMetrics(plan)

      if (aggregated.nonEmpty) {
        val rb1Stalls = aggregated.getOrElse("rb1_full_stalls_count", 0L)
        val rb1Time = aggregated.getOrElse("rb1_full_stalls_time_ms", 0L)
        val rb2FullStalls = aggregated.getOrElse("rb2_full_stalls_count", 0L)
        val rb2FullTime = aggregated.getOrElse("rb2_full_stalls_time_ms", 0L)
        val rb2EmptyStalls = aggregated.getOrElse("rb2_empty_stalls_count", 0L)
        val rb2EmptyTime = aggregated.getOrElse("rb2_empty_stalls_time_ms", 0L)

        val rb1Avg = if (rb1Stalls > 0) rb1Time.toDouble / rb1Stalls else 0.0
        val rb2FullAvg = if (rb2FullStalls > 0) rb2FullTime.toDouble / rb2FullStalls else 0.0
        val rb2EmptyAvg = if (rb2EmptyStalls > 0) rb2EmptyTime.toDouble / rb2EmptyStalls else 0.0

        println(f"    [Backpressure Stats]")
        println(f"      -> Thread 1 (Scala Reader) RB1 Full Stalls   : $rb1Stalls%,d stalls, total stalled time = $rb1Time%,d ms, avg = $rb1Avg%.3f ms")
        println(f"      -> Thread 2 (Odin Parser) RB2 Full Stalls    : $rb2FullStalls%,d stalls, total stalled time = $rb2FullTime%,d ms, avg = $rb2FullAvg%.3f ms")
        println(f"      -> Spark Executor Thread RB2 Empty Stalls    : $rb2EmptyStalls%,d stalls, total stalled time = $rb2EmptyTime%,d ms, avg = $rb2EmptyAvg%.3f ms")
      } else {
        println("    [Backpressure Stats] No custom backpressure metrics found in execution plan.")
      }
    } catch {
      case e: Throwable =>
        println(s"    [Backpressure Stats] Failed to extract metrics: ${e.getMessage}")
    }
  }
}
