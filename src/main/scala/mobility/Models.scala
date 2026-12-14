package mobility

import java.time.LocalDateTime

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

  // Generate a mobility key
  def mobilityKey(timestamp: LocalDateTime, locationId: Long): MobilityKey =
    (
      timestamp.getYear,
      timestamp.getMonthValue,
      timestamp.getHour,
      locationId
    )
}