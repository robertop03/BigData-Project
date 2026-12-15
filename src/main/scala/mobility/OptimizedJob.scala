package mobility

import org.apache.spark.rdd.RDD
import org.apache.spark.broadcast.Broadcast
import org.apache.spark.storage.StorageLevel
import mobility.Models._

object OptimizedJob {

  // PART 1 - Zone Mobility Flow Analysis

  def calculateMobility(
    validTrips: RDD[Trip],
    numPartitions: Int
  ): RDD[(MobilityKey, Flow)] = {
    validTrips
      .flatMap { trip =>
        Seq(
          (mobilityKey(trip.pickupDatetime, trip.pickupLocationId), (1L, 0L)),
          (mobilityKey(trip.dropoffDatetime, trip.dropoffLocationId), (0L, 1L))
        )
      }
      .reduceByKey((a, b) => (a._1 + b._1, a._2 + b._2), numPartitions)
      .mapValues { flows =>
        val pickups = flows._1
        val dropoffs = flows._2
        (pickups, dropoffs, dropoffs - pickups)
      }
  }

  // PART 2 - Origin-Destination Analysis

  def mergeRouteStats(a: RouteStats, b: RouteStats): RouteStats = {
    (
      a._1 + b._1,
      a._2 + b._2,
      math.min(a._3, b._3),
      math.max(a._4, b._4)
    )
  }

  def calculateRoutes(
    validTrips: RDD[Trip],
    numPartitions: Int
  ): RDD[(RouteKey, RouteStats)] = {
    validTrips
      .map { trip =>
        val origin = mobilityKey(trip.pickupDatetime, trip.pickupLocationId)
        val destination = mobilityKey(trip.dropoffDatetime, trip.dropoffLocationId)
        ((origin, destination), (1L, trip.tripTime, trip.tripTime, trip.tripTime))
      }
      .reduceByKey((a, b) => mergeRouteStats(a, b), numPartitions)
  }

  // PART 3 - Mobility Indicators Integration

  def integrateMobility(
    routeStats: RDD[(RouteKey, RouteStats)],
    zoneMobility: RDD[(MobilityKey, Flow)],
    numPartitions: Int
  ): RDD[(RouteKey, RouteMetrics)] = {
    val routesByOrigin = routeStats.map { case ((origin, destination), stats) =>
      (origin, (destination, stats))
    }

    val originJoined = routesByOrigin.join(zoneMobility, numPartitions)

    val routesByDestination = originJoined.map {
      case (origin, ((destination, stats), originFlow)) =>
        (destination, (origin, stats, originFlow))
    }

    val destinationJoined = routesByDestination.join(zoneMobility, numPartitions)

    destinationJoined.map {
      case (destination, ((origin, stats, originFlow), destinationFlow)) =>
        ((origin, destination), (stats, originFlow, destinationFlow))
    }
  }

  // PART 4 - Broadcast Geographic Enrichment

  def enrichRoutes(
    integratedRoutes: RDD[(RouteKey, RouteMetrics)],
    zonesBroadcast: Broadcast[scala.collection.Map[Long, ZoneInfo]]
  ): RDD[(RouteKey, EnrichedMetrics)] = {
    integratedRoutes.map { case ((origin, destination), metrics) =>
      val originGeo = zonesBroadcast.value(origin._4)
      val destinationGeo = zonesBroadcast.value(destination._4)
      ((origin, destination), (metrics, originGeo, destinationGeo))
    }
  }

  // PART 5 - Borough Aggregation

  def mergeBoroughStats(a: BoroughStats, b: BoroughStats): BoroughStats = {
    (
      a._1 + b._1,
      a._2 + b._2,
      math.min(a._3, b._3),
      math.max(a._4, b._4),
      a._5 + b._5,
      a._6 + b._6
    )
  }

  def aggregateBoroughs(
    enrichedRoutes: RDD[(RouteKey, EnrichedMetrics)],
    numPartitions: Int
  ): RDD[(BoroughKey, BoroughStats)] = {
    enrichedRoutes
      .map {
        case (
          (origin, destination),
          ((stats, originFlow, destinationFlow), originGeo, destinationGeo)
        ) =>
          val key = (
            origin._1,
            origin._2,
            origin._3,
            originGeo._1,
            destinationGeo._1
          )
          val value = (
            stats._1,
            stats._2,
            stats._3,
            stats._4,
            stats._1 * originFlow._3,
            stats._1 * destinationFlow._3
          )
          (key, value)
      }
      .reduceByKey((a, b) => mergeBoroughStats(a, b), numPartitions)
  }

  // Execute the optimized pipeline

  def run(
    validTrips: RDD[Trip],
    zonesBroadcast: Broadcast[scala.collection.Map[Long, ZoneInfo]],
    numPartitions: Int
  ): JobResults = {
    val zoneMobility = calculateMobility(validTrips, numPartitions)
      .persist(StorageLevel.MEMORY_AND_DISK)

    val routeStats = calculateRoutes(validTrips, numPartitions)

    val integratedRoutes = integrateMobility(
      routeStats,
      zoneMobility,
      numPartitions
    )

    val enrichedRoutes = enrichRoutes(
      integratedRoutes,
      zonesBroadcast
    )

    val finalMobility = aggregateBoroughs(
      enrichedRoutes,
      numPartitions
    )

    JobResults(zoneMobility, enrichedRoutes, finalMobility)
  }
}