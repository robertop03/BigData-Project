package mobility

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.StructType
import mobility.Models._

object FullResultsValidation {

  case class ValidationResult(
    table: String,
    baselineRows: Long,
    optimizedRows: Long,
    missingInBaseline: Long,
    missingInOptimized: Long,
    duplicateBaselineKeys: Long,
    duplicateOptimizedKeys: Long,
    differentValues: Long,
    invalidRows: Long,
    passed: Boolean
  )

  private def compare(
    spark: SparkSession,
    table: String,
    baselineRun: String,
    optimizedRun: String,
    schema: StructType
  ): ValidationResult = {
    val baselinePath = s"$baselineRun/$table"
    val optimizedPath = s"$optimizedRun/$table"

    // Only compare successfully exported results.
    Seq(baselinePath, optimizedPath).foreach { path =>
      val marker = new Path(s"$path/_SUCCESS")
      require(marker.getFileSystem(spark.sparkContext.hadoopConfiguration).exists(marker),
        s"Missing _SUCCESS: $path")
    }

    val baseline = spark.read.schema(schema).option("mode", "FAILFAST")
      .json(baselinePath).withColumn("source", lit("baseline"))
    val optimized = spark.read.schema(schema).option("mode", "FAILFAST")
      .json(optimizedPath).withColumn("source", lit("optimized"))

    // Group by key, independently of output ordering and partitioning.
    // The full nested value is compared, not just a checksum.
    val perKey = baseline.unionByName(optimized)
      .groupBy("key")
      .agg(
        count(when(col("source") === "baseline", 1)).as("b"),
        count(when(col("source") === "optimized", 1)).as("o"),
        countDistinct(col("value")).as("distinctValues"),
        count(when(col("key").isNull || col("value").isNull, 1)).as("invalid")
      )

    val totals = perKey.agg(
      coalesce(sum(col("b")), lit(0L)).as("baselineRows"),
      coalesce(sum(col("o")), lit(0L)).as("optimizedRows"),
      count(when(col("b") === 0, 1)).as("missingInBaseline"),
      count(when(col("o") === 0, 1)).as("missingInOptimized"),
      count(when(col("b") > 1, 1)).as("duplicateBaselineKeys"),
      count(when(col("o") > 1, 1)).as("duplicateOptimizedKeys"),
      count(when(col("b") === 1 && col("o") === 1 &&
        col("distinctValues") =!= 1, 1)).as("differentValues"),
      coalesce(sum(col("invalid")), lit(0L)).as("invalidRows")
    ).first()

    val baselineRows = totals.getAs[Long]("baselineRows")
    val optimizedRows = totals.getAs[Long]("optimizedRows")
    val missingInBaseline = totals.getAs[Long]("missingInBaseline")
    val missingInOptimized = totals.getAs[Long]("missingInOptimized")
    val duplicateBaselineKeys = totals.getAs[Long]("duplicateBaselineKeys")
    val duplicateOptimizedKeys = totals.getAs[Long]("duplicateOptimizedKeys")
    val differentValues = totals.getAs[Long]("differentValues")
    val invalidRows = totals.getAs[Long]("invalidRows")

    val passed = baselineRows > 0 && baselineRows == optimizedRows &&
      missingInBaseline == 0 && missingInOptimized == 0 &&
      duplicateBaselineKeys == 0 && duplicateOptimizedKeys == 0 &&
      differentValues == 0 && invalidRows == 0

    ValidationResult(table, baselineRows, optimizedRows, missingInBaseline,
      missingInOptimized, duplicateBaselineKeys, duplicateOptimizedKeys,
      differentValues, invalidRows, passed)
  }

  def main(args: Array[String]): Unit = {
    require(args.length == 3, "Expected baseline run, optimized run and validation output paths")
    val spark = SparkSession.builder()
      .appName("NYC Mobility - Full results validation")
      .getOrCreate()
    import spark.implicits._
    spark.sparkContext.setLogLevel("WARN")

    try {
      // Derive explicit JSON schemas from the same types used by ResultExporter.
      val schemas = Seq(
        "zone_mobility" -> spark.emptyDataset[(MobilityKey, Flow)].toDF("key", "value").schema,
        "enriched_routes" -> spark.emptyDataset[(RouteKey, EnrichedMetrics)].toDF("key", "value").schema,
        "final_mobility" -> spark.emptyDataset[(BoroughKey, BoroughStats)].toDF("key", "value").schema
      )
      val results = schemas.map { case (table, schema) =>
        val result = compare(spark, table, args(0), args(1), schema)
        println(result)
        result
      }

      // Save a small report for local analysis and submission.
      val report = results.toDS()
      report.show(false)
      report.coalesce(1).write.mode("errorifexists").json(args(2))
      require(results.forall(_.passed), "Full results validation failed; inspect the report.")
      println("FULL RESULTS VALIDATION PASSED")
    } finally {
      spark.stop()
    }
  }
}
