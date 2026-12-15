
package mobility

import java.time.LocalDateTime
import org.apache.spark.rdd.RDD

object Models {

  // Trip record
  case class Trip(
    pickupDatetime: LocalDateTime,
    dropoffDatetime: LocalDateTime,
    pickupLocationId: Long,
    dropoffLocationId: Long,
    tripTime: Long
  )

  // Temporal and geographic key
  type MobilityKey = (Int, Int, Int, Long)

  // Borough, zone, service zone
  type ZoneInfo = (String, String, String)

  // Pickups, dropoffs, net flow
  type Flow = (Long, Long, Long)

  // Origin and destination keys
  type RouteKey = (MobilityKey, MobilityKey)

  // Count, total duration, min duration, max duration
  type RouteStats = (Long, Long, Long, Long)

  // Route statistics and mobility indicators
  type RouteMetrics = (RouteStats, Flow, Flow)

  // Route metrics and geographic information
  type EnrichedMetrics = (RouteMetrics, ZoneInfo, ZoneInfo)

  // Year, month, hour, origin borough, destination borough
  type BoroughKey = (Int, Int, Int, String, String)

  // Count, duration statistics and weighted net flows
  type BoroughStats = (Long, Long, Long, Long, Long, Long)

  // Generate a mobility key
  def mobilityKey(timestamp: LocalDateTime, locationId: Long): MobilityKey =
    (
      timestamp.getYear,
      timestamp.getMonthValue,
      timestamp.getHour,
      locationId
    )

  // Final job outputs
  case class JobResults(
    zoneMobility: RDD[(MobilityKey, Flow)],
    enrichedRoutes: RDD[(RouteKey, EnrichedMetrics)],
    finalMobility: RDD[(BoroughKey, BoroughStats)]
  )
}
