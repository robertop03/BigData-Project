package mobility

import java.time.LocalDateTime
import org.apache.spark.{SparkConf, SparkContext}
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import mobility.Models._

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class OptimizedJobTest {
  private var context: SparkContext = _

  @Test
  def calculateMobilityAndRoutesHandleTripsWithinTheSameMobilityKey(): Unit = {
    val trips = Seq(
      Trip(
        LocalDateTime.of(2024, 1, 1, 8, 0),
        LocalDateTime.of(2024, 1, 1, 8, 15),
        1L,
        1L,
        900L
      ),
      Trip(
        LocalDateTime.of(2024, 1, 1, 8, 30),
        LocalDateTime.of(2024, 1, 1, 9, 0),
        1L,
        2L,
        1200L
      ),
      Trip(
        LocalDateTime.of(2024, 1, 1, 9, 10),
        LocalDateTime.of(2024, 1, 1, 10, 0),
        2L,
        1L,
        1800L
      )
    )
    val tripRdd = context.parallelize(trips, 2)

    val expectedFlows = Map(
      ((2024, 1, 8, 1L): MobilityKey) -> (2L, 1L, -1L),
      ((2024, 1, 9, 2L): MobilityKey) -> (1L, 1L, 0L),
      ((2024, 1, 10, 1L): MobilityKey) -> (0L, 1L, 1L)
    )
    val baselineFlows = BaselineJob.calculateMobility(tripRdd).collect().toMap
    val optimizedFlows = OptimizedJob.calculateMobility(tripRdd, 2).collect().toMap

    assertEquals(expectedFlows, baselineFlows)
    assertEquals(expectedFlows, optimizedFlows)

    val expectedRouteStats = Map(
      (
        ((2024, 1, 8, 1L): MobilityKey),
        ((2024, 1, 8, 1L): MobilityKey)
      ) -> (1L, 900L, 900L, 900L),
      (
        ((2024, 1, 8, 1L): MobilityKey),
        ((2024, 1, 9, 2L): MobilityKey)
      ) -> (1L, 1200L, 1200L, 1200L),
      (
        ((2024, 1, 9, 2L): MobilityKey),
        ((2024, 1, 10, 1L): MobilityKey)
      ) -> (1L, 1800L, 1800L, 1800L)
    )
    val baselineRoutes = BaselineJob.calculateRoutes(tripRdd).collect().toMap
    val optimizedRoutes = OptimizedJob.calculateRoutes(tripRdd, 2).collect().toMap

    assertEquals(expectedRouteStats, baselineRoutes)
    assertEquals(expectedRouteStats, optimizedRoutes)
  }

  @BeforeAll
  def startSpark(): Unit = {
    val conf = new SparkConf()
      .setMaster("local[2]")
      .setAppName("OptimizedJobTest")
      .set("spark.ui.enabled", "false")
      .set("spark.driver.host", "127.0.0.1")
      .set("spark.driver.bindAddress", "127.0.0.1")
    context = new SparkContext(conf)
    context.setLogLevel("ERROR")
  }

  @AfterAll
  def stopSpark(): Unit = {
    if (context != null) {
      context.stop()
    }
  }
}
