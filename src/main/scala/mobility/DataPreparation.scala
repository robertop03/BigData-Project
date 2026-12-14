
package mobility

import java.time.LocalDateTime
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.Row
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.types.TimestampNTZType

import mobility.Models._

object DataPreparation {

  // Read and normalize a Parquet dataset
  def loadTripFile(spark: SparkSession, path: String): DataFrame = {

    val df = spark.read.parquet(path)

    require(
      df.schema("pickup_datetime").dataType == TimestampNTZType &&
      df.schema("dropoff_datetime").dataType == TimestampNTZType,
      s"Unexpected timestamp types in $path"
    )

    df.select(
      col("pickup_datetime"),
      col("dropoff_datetime"),
      col("PULocationID").cast("long").alias("PULocationID"),
      col("DOLocationID").cast("long").alias("DOLocationID"),
      col("trip_time").cast("long").alias("trip_time")
    )
  }

  // Load and combine trip datasets
  def loadTrips(spark: SparkSession, paths: Seq[String]): RDD[Row] =
    paths
      .map(path => loadTripFile(spark, path))
      .reduce((a, b) => a.unionByName(b))
      .rdd

  // Parse a geographic record
  def parseZone(row: Row): (Long, ZoneInfo) = {

    require(!row.anyNull, "Invalid geographic record")

    (
      row.getAs[Long]("LocationID"),
      (
        row.getAs[String]("Borough"),
        row.getAs[String]("Zone"),
        row.getAs[String]("service_zone")
      )
    )
  }

  // Load geographic lookup
  def loadZones(spark: SparkSession, path: String): RDD[(Long, ZoneInfo)] =
    spark.read
      .option("header", "true")
      .option("mode", "FAILFAST")
      .csv(path)
      .select(
        col("LocationID").cast("long").alias("LocationID"),
        col("Borough"),
        col("Zone"),
        col("service_zone")
      )
      .rdd
      .map(row => parseZone(row))

  // Clean and parse trip records
  def cleanTrips(trips: RDD[Row], validZoneIds: Set[Long]): RDD[Trip] =
    trips
      .filter(row => !row.anyNull)
      .map(row => Trip(
        row.getAs[LocalDateTime]("pickup_datetime"),
        row.getAs[LocalDateTime]("dropoff_datetime"),
        row.getAs[Long]("PULocationID"),
        row.getAs[Long]("DOLocationID"),
        row.getAs[Long]("trip_time")
      ))
      .filter(trip =>
        trip.tripTime > 0 &&
        !trip.dropoffDatetime.isBefore(trip.pickupDatetime) &&
        validZoneIds.contains(trip.pickupLocationId) &&
        validZoneIds.contains(trip.dropoffLocationId)
      )
}
