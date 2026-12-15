package mobility

import org.apache.spark.sql.SparkSession

object MobilityApp {

  def main(args: Array[String]): Unit = {

    // Read input arguments
    require(args.length >= 2, "Expected zones path and trip paths")

    val zonesPath = args(0)
    val tripsPaths = args.drop(1).toSeq

    // Initialize Spark
    val spark = SparkSession
      .builder()
      .appName("NYC Mobility - Scala Baseline")
      .getOrCreate()

    val sc = spark.sparkContext

    sc.setLogLevel("WARN")

    try {
      // Spark configuration
      println("\n--- SPARK CONFIGURATION ---")
      println(s"Spark version: ${spark.version}")
      println(s"Spark master: ${sc.master}")
      println(s"Default parallelism: ${sc.defaultParallelism}")

      // Load datasets
      val trips = DataPreparation.loadTrips(spark, tripsPaths)
      val zones = DataPreparation.loadZones(spark, zonesPath)

      // Validate geographic identifiers
      val zoneIds = zones.keys.collect()
      val validZoneIds = zoneIds.toSet
      require(validZoneIds.nonEmpty, "Empty geographic lookup")
      require(zoneIds.length == validZoneIds.size, "Duplicate geographic IDs")

      // Clean trip records
      val validTrips = DataPreparation.cleanTrips(trips, validZoneIds)

      // Count original and valid trips
      val totalCount = trips.count()
      val validCount = validTrips.count()
      require(validCount > 0 && validCount <= totalCount)

      // Display validation results
      println("\n--- DATA PREPARATION SUMMARY ---")
      println(s"Original trips: $totalCount")
      println(s"Valid trips: $validCount")
      println(s"Removed trips: ${totalCount - validCount}")
      println(s"Unique geographic IDs: ${validZoneIds.size}")
      println(s"Input partitions: ${trips.getNumPartitions}")
      println("\nFirst 5 valid trips:")
      validTrips.take(5).foreach(println)
      println("\nData preparation completed successfully.")

      // Execute the baseline job
      val results = BaselineJob.run(validTrips, zones)

      // Count output records
      val mobilityGroups = results.zoneMobility.count()
      val enrichedGroups = results.enrichedRoutes.count()
      val finalGroups = results.finalMobility.count()

      // Validate trip conservation
      val totalFinalTrips = results.finalMobility.values
        .map(x => x._1)
        .fold(0L)(_ + _)

      // Validate duration conservation
      val totalFinalDuration = results.finalMobility.values
        .map(x => x._2)
        .fold(0L)(_ + _)

      val originalDuration = validTrips
        .map(trip => trip.tripTime)
        .fold(0L)(_ + _)

      // Display results
      println("\n--- BASELINE RESULTS ---")
      println(s"Mobility groups: $mobilityGroups")
      println(s"Enriched route groups: $enrichedGroups")
      println(s"Final mobility groups: $finalGroups")
      println(s"Total final trips: $totalFinalTrips")
      println(s"Total final duration: $totalFinalDuration")
      println(s"Original total duration: $originalDuration")

      require(totalFinalTrips == validCount)
      require(totalFinalDuration == originalDuration)

      // Inspect final records
      println("\nFirst 5 final mobility records:")
      results.finalMobility.take(5).foreach(println)

      // Inspect execution structure
      println("\n--- EXECUTION INFORMATION ---")
      println(s"Mobility partitions: ${results.zoneMobility.getNumPartitions}")
      println(s"Enriched route partitions: ${results.enrichedRoutes.getNumPartitions}")
      println(s"Final mobility partitions: ${results.finalMobility.getNumPartitions}")

      println("\n--- FINAL RDD LINEAGE ---")
      println(results.finalMobility.toDebugString)

      println("\nBaseline validation completed successfully.")

    } finally {
      spark.stop()
      println("Spark session stopped successfully.")
    }
  }
}