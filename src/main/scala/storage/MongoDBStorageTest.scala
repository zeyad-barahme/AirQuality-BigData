package storage

import common.ProjectConfig
import streaming.AirQualityAnalytics
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import java.util.UUID

object MongoDBStorageTest {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("MongoDB Storage Test")
      .master("local[2]")
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.sql.shuffle.partitions", "4")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    import spark.implicits._

    val testDatabase =
      "air_quality_test_" +
        UUID.randomUUID().toString.replace("-", "")

    def readCollection(collection: String): DataFrame = {
      spark.read
        .format("mongodb")
        .option("connection.uri", ProjectConfig.MongoUri)
        .option("database", testDatabase)
        .option("collection", collection)
        .option(
          "partitioner",
          "com.mongodb.spark.sql.connector.read.partitioner.SinglePartitionPartitioner"
        )
        .load()
    }

    try {

      val readings = Seq(
        ("TEST001", "S01", "Nablus",
          35.5, 70.0, 22.0, 55.0,
          "2026-12-12T10:01:00Z"),

        ("TEST002", "S02", "Nablus",
          82.0, 160.0, 24.0, 60.0,
          "2026-12-12T10:02:00Z")

      ).toDF(
        "reading_id",
        "sensor_id",
        "location",
        "pm25",
        "pm10",
        "temperature",
        "humidity",
        "timestamp"
      ).withColumn(
        "timestamp",
        to_timestamp(col("timestamp"))
      )

      println("Test database: " + testDatabase)

      // Test 1: Save readings

      MongoDBStorage.saveReadings(
        readings, testDatabase
      )

      println("TEST 1: Readings saved.")

      // Test 2: Save pollution alerts

      val alerts =
        AirQualityAnalytics.pollutionAlerts(readings)

      MongoDBStorage.saveAlerts(
        alerts, testDatabase
      )

      println("TEST 2: Alerts saved.")

      // Test 3: Save initial window statistics

      val initialReadings =
        readings.filter(col("reading_id") === "TEST001")

      val initialStatistics =
        AirQualityAnalytics.windowStatistics(initialReadings)

      MongoDBStorage.saveStatistics(
        initialStatistics, testDatabase
      )

      val initialCount = readCollection(
        ProjectConfig.StatisticsCollection
      ).select("reading_count").first().getLong(0)

      require(initialCount == 1L)

      println("TEST 3: Initial statistics saved.")

      // Test 4: Update window statistics

      val updatedStatistics =
        AirQualityAnalytics.windowStatistics(readings)

      MongoDBStorage.saveStatistics(
        updatedStatistics, testDatabase
      )

      println("TEST 4: Statistics updated.")

      // Test 5: Save the same records again

      MongoDBStorage.saveReadings(
        readings, testDatabase
      )

      MongoDBStorage.saveAlerts(
        alerts, testDatabase
      )

      MongoDBStorage.saveStatistics(
        updatedStatistics, testDatabase
      )

      // Retrieve saved data

      val savedReadings =
        readCollection(ProjectConfig.ReadingsCollection)

      val savedAlerts =
        readCollection(ProjectConfig.AlertsCollection)

      val savedStatistics =
        readCollection(ProjectConfig.StatisticsCollection)

      println("Saved readings:")
      savedReadings.show(false)

      println("Saved alerts:")
      savedAlerts.show(false)

      println("Saved statistics:")
      savedStatistics.show(false)

      val readingsCount = savedReadings.count()
      val alertsCount = savedAlerts.count()
      val statisticsCount = savedStatistics.count()

      require(readingsCount == 2L,
        "Duplicate readings detected!")

      require(alertsCount == 1L,
        "Duplicate alerts detected!")

      require(statisticsCount == 1L,
        "Duplicate statistics detected!")

      val finalStatistics = savedStatistics
        .select("reading_count", "avg_pm25", "avg_pm10")
        .first()

      require(finalStatistics.getLong(0) == 2L)
      require(finalStatistics.getDouble(1) == 58.75)
      require(finalStatistics.getDouble(2) == 115.0)

      println(s"Readings count: $readingsCount")
      println(s"Alerts count: $alertsCount")
      println(s"Statistics count: $statisticsCount")

      println("TEST 5: No duplicate records.")
      println("TEST 6: Statistics values are correct.")
      println("ALL STORAGE TESTS PASSED!")

    } finally {
      spark.stop()
    }
  }
}