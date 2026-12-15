package mobility

import org.apache.spark.sql.SparkSession
import org.apache.spark.rdd.RDD
import org.apache.spark.storage.StorageLevel
import mobility.Models._

object MobilityApp {

  // Validate and inspect job results
  def validateResults(
    results: JobResults,
    validTrips: RDD[Trip],
    validCount: Long,
    mode: String
  ): Unit = {
    val mobilityGroups = results.zoneMobility.count()
    val enrichedGroups = results.enrichedRoutes.count()
    val finalGroups = results.finalMobility.count()

    val totalFinalTrips = results.finalMobility.values
      .map(x => x._1)
      .fold(0L)(_ + _)

    val totalFinalDuration = results.finalMobility.values
      .map(x => x._2)
      .fold(0L)(_ + _)

    val originalDuration = validTrips
      .map(trip => trip.tripTime)
      .fold(0L)(_ + _)

    println(s"\n--- ${mode.toUpperCase} RESULTS ---")
    println(s"Mobility groups: $mobilityGroups")
    println(s"Enriched route groups: $enrichedGroups")
    println(s"Final mobility groups: $finalGroups")
    println(s"Total final trips: $totalFinalTrips")
    println(s"Total final duration: $totalFinalDuration")
    println(s"Original total duration: $originalDuration")

    require(totalFinalTrips == validCount)
    require(totalFinalDuration == originalDuration)

    println("\nFirst 5 final mobility records:")
    results.finalMobility.take(5).foreach(println)

    println("\n--- EXECUTION INFORMATION ---")
    println(s"Mobility partitions: ${results.zoneMobility.getNumPartitions}")
    println(s"Enriched route partitions: ${results.enrichedRoutes.getNumPartitions}")
    println(s"Final mobility partitions: ${results.finalMobility.getNumPartitions}")

    println("\n--- FINAL RDD LINEAGE ---")
    println(results.finalMobility.toDebugString)

    println("\nJob validation completed successfully.")
  }

  // Application entry point
  def main(args: Array[String]): Unit = {
    require(
      args.length >= 4,
      "Expected mode, output path, zones path and trip paths"
    )

    // Read input arguments
    val mode = args(0)
    val outputRoot = args(1)
    val zonesPath = args(2)
    val tripsPaths = args.drop(3).toSeq

    require(mode == "baseline" || mode == "optimized", "Invalid job mode")

    // Initialize Spark
    val spark = SparkSession
      .builder()
      .appName(s"NYC Mobility - Scala $mode")
      .getOrCreate()

    val sc = spark.sparkContext
    val validate = sc.getConf.getBoolean("spark.mobility.validate", true)

    sc.setLogLevel("WARN")

    try {
      // Spark configuration
      println("\n--- SPARK CONFIGURATION ---")
      println(s"Spark version: ${spark.version}")
      println(s"Spark master: ${sc.master}")
      println(s"Default parallelism: ${sc.defaultParallelism}")
      println(s"Validation enabled: $validate")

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

      // Persist valid trips only in optimized mode
      if (mode == "optimized") {
        validTrips.persist(StorageLevel.MEMORY_AND_DISK_SER)
      }

      // Evaluate trip counts only when validation is enabled
      lazy val totalCount = trips.count()
      lazy val validCount = validTrips.count()

      if (validate) {
        require(validCount > 0 && validCount <= totalCount)

        println(s"Original trips: $totalCount")
        println(s"Valid trips: $validCount")
        println(s"Removed trips: ${totalCount - validCount}")
      }

      println(s"Unique geographic IDs: ${validZoneIds.size}")
      println(s"Input partitions: ${trips.getNumPartitions}")

      // Execute the selected job
      if (mode == "baseline") {
        val results = BaselineJob.run(validTrips, zones)

        if (validate) {
          validateResults(results, validTrips, validCount, mode)
        }

        ResultExporter.exportResults(spark, results, outputRoot, mode)

      } else {
        // Configure optimized partitions
        val numPartitions = sc.getConf.getInt(
          "spark.mobility.partitions",
          sc.defaultParallelism * 2
        )

        require(numPartitions > 0, "Invalid number of partitions")

        println(s"\nConfigured partitions: $numPartitions")

        // Broadcast geographic lookup
        val zonesBroadcast = sc.broadcast(zones.collectAsMap())

        // Execute optimized job
        val results = OptimizedJob.run(
          validTrips,
          zonesBroadcast,
          numPartitions
        )

        if (validate) {
          validateResults(results, validTrips, validCount, mode)
        }

        ResultExporter.exportResults(spark, results, outputRoot, mode)

        // Release persisted and broadcast resources
        results.zoneMobility.unpersist()
        validTrips.unpersist()
        zonesBroadcast.destroy()

        println("\nPersisted and broadcast resources released.")
      }
    } finally {
      spark.stop()
      println("Spark session stopped successfully.")
    }
  }
}