package mobility

import org.apache.spark.rdd.RDD
import mobility.Models._

object BaselineJob {

  // PART 1 - Zone Mobility Flow Analysis

  def calculateMobility(validTrips: RDD[Trip]): RDD[(MobilityKey, Flow)] = {
    val pickupFlows = validTrips
      .map(trip => (mobilityKey(trip.pickupDatetime, trip.pickupLocationId), 1L))
      .groupByKey()
      .mapValues(values => values.sum)

    val dropoffFlows = validTrips
      .map(trip => (mobilityKey(trip.dropoffDatetime, trip.dropoffLocationId), 1L))
      .groupByKey()
      .mapValues(values => values.sum)

    pickupFlows
      .fullOuterJoin(dropoffFlows)
      .mapValues { flows =>
        val pickups = flows._1.getOrElse(0L)
        val dropoffs = flows._2.getOrElse(0L)
        (pickups, dropoffs, dropoffs - pickups)
      }
  }

  // PART 2 - Origin-Destination Analysis

  def calculateRoutes(validTrips: RDD[Trip]): RDD[(RouteKey, RouteStats)] =
    validTrips
      .map { trip =>
        val origin = mobilityKey(trip.pickupDatetime, trip.pickupLocationId)
        val destination = mobilityKey(trip.dropoffDatetime, trip.dropoffLocationId)
        ((origin, destination), trip.tripTime)
      }
      .groupByKey()
      .mapValues(durations =>
        (
          durations.size.toLong,
          durations.sum,
          durations.min,
          durations.max
        )
      )

  // PART 3 - Mobility Indicators Integration

  def integrateMobility(
    routeStats: RDD[(RouteKey, RouteStats)],
    zoneMobility: RDD[(MobilityKey, Flow)]
  ): RDD[(RouteKey, RouteMetrics)] = {
    val routesByOrigin = routeStats.map { case ((origin, destination), stats) =>
      (origin, (destination, stats))
    }

    val originJoined = routesByOrigin.join(zoneMobility)

    val routesByDestination = originJoined.map {
      case (origin, ((destination, stats), originFlow)) =>
        (destination, (origin, stats, originFlow))
    }

    val destinationJoined = routesByDestination.join(zoneMobility)

    destinationJoined.map {
      case (destination, ((origin, stats, originFlow), destinationFlow)) =>
        ((origin, destination), (stats, originFlow, destinationFlow))
    }
  }

  // PART 4 - Geographic Enrichment

  def enrichRoutes(
    integratedRoutes: RDD[(RouteKey, RouteMetrics)],
    zones: RDD[(Long, ZoneInfo)]
  ): RDD[(RouteKey, EnrichedMetrics)] = {
    val routesByOriginId = integratedRoutes.map { case ((origin, destination), metrics) =>
      (origin._4, ((origin, destination), metrics))
    }

    val originGeoJoined = routesByOriginId.join(zones)

    val routesByDestinationId = originGeoJoined.map {
      case (_, (((origin, destination), metrics), originGeo)) =>
        (destination._4, ((origin, destination), metrics, originGeo))
    }

    val destinationGeoJoined = routesByDestinationId.join(zones)

    destinationGeoJoined.map {
      case (_, ((routeKey, metrics, originGeo), destinationGeo)) =>
        (routeKey, (metrics, originGeo, destinationGeo))
    }
  }

  // PART 5 - Borough Aggregation

  def aggregateBoroughs(
    enrichedRoutes: RDD[(RouteKey, EnrichedMetrics)]
  ): RDD[(BoroughKey, BoroughStats)] = {
    val boroughPairs = enrichedRoutes.map {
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

    boroughPairs
      .groupByKey()
      .mapValues(values =>
        (
          values.map(x => x._1).sum,
          values.map(x => x._2).sum,
          values.map(x => x._3).min,
          values.map(x => x._4).max,
          values.map(x => x._5).sum,
          values.map(x => x._6).sum
        )
      )
  }

  // Execute the baseline pipeline

  def run(
    validTrips: RDD[Trip],
    zones: RDD[(Long, ZoneInfo)]
  ): JobResults = {
    val zoneMobility = calculateMobility(validTrips)
    val routeStats = calculateRoutes(validTrips)
    val integratedRoutes = integrateMobility(routeStats, zoneMobility)
    val enrichedRoutes = enrichRoutes(integratedRoutes, zones)
    val finalMobility = aggregateBoroughs(enrichedRoutes)

    JobResults(zoneMobility, enrichedRoutes, finalMobility)
  }
}