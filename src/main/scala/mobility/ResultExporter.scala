package mobility

import java.time.LocalDateTime
import java.time.format.DateTimeFormatter
import org.apache.spark.sql.SparkSession
import mobility.Models._

object ResultExporter {

  def exportResults(
    spark: SparkSession,
    results: JobResults,
    outputRoot: String,
    mode: String
  ): Unit = {
    import spark.implicits._

    // Create a unique output directory
    val runId = LocalDateTime
      .now()
      .format(DateTimeFormatter.ofPattern("yyyyMMdd_HHmmss_SSSSSS"))

    val outputDir = s"$outputRoot/$mode/run_$runId"

    // Export mobility indicators
    results.zoneMobility
      .toDF("key", "value")
      .write
      .json(s"$outputDir/zone_mobility")

    // Export enriched routes
    results.enrichedRoutes
      .toDF("key", "value")
      .write
      .json(s"$outputDir/enriched_routes")

    // Export final mobility indicators
    results.finalMobility
      .toDF("key", "value")
      .write
      .json(s"$outputDir/final_mobility")

    println(s"Results exported to: $outputDir")
  }
}