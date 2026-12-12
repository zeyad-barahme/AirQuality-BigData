package analytics

import common.ProjectConfig
import org.apache.spark.sql.{DataFrame, SparkSession}

object BatchAnalytics {

  private def readCollection(
                              spark: SparkSession,
                              database: String,
                              collection: String
                            ): DataFrame = {

    spark.read
      .format("mongodb")
      .option("connection.uri", ProjectConfig.MongoUri)
      .option("database", database)
      .option("collection", collection)
      .option(
        "partitioner",
        "com.mongodb.spark.sql.connector.read.partitioner.SinglePartitionPartitioner"
      )
      .load()
  }

  def main(args: Array[String]): Unit = {

    val database =
      args.headOption.getOrElse(ProjectConfig.DatabaseName)

    val spark = SparkSession.builder()
      .appName("Air Quality Batch Analytics")
      .master("local[2]")
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.sql.shuffle.partitions", "4")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {

      println(s"Database: $database")

      // Read MongoDB collections

      val readings = readCollection(
        spark,
        database,
        ProjectConfig.ReadingsCollection
      )

      val alerts = readCollection(
        spark,
        database,
        ProjectConfig.AlertsCollection
      )

      val statistics = readCollection(
        spark,
        database,
        ProjectConfig.StatisticsCollection
      )

      // Create temporary SQL views

      readings.createOrReplaceTempView("readings")
      alerts.createOrReplaceTempView("alerts")
      statistics.createOrReplaceTempView("window_statistics")

      // Query 1: General overview

      println("\nQUERY 1: General Overview")

      spark.sql("""
        SELECT
          COUNT(*) AS total_readings,
          COUNT(DISTINCT sensor_id) AS total_sensors,
          COUNT(DISTINCT location) AS total_locations,
          ROUND(AVG(pm25), 2) AS avg_pm25,
          ROUND(AVG(pm10), 2) AS avg_pm10
        FROM readings
      """).show(false)

      // Query 2: Pollution by location

      println("\nQUERY 2: Pollution by Location")

      spark.sql("""
        SELECT
          location,
          COUNT(*) AS reading_count,
          ROUND(AVG(pm25), 2) AS avg_pm25,
          ROUND(AVG(pm10), 2) AS avg_pm10,
          MAX(pm25) AS max_pm25,
          MAX(pm10) AS max_pm10
        FROM readings
        GROUP BY location
        ORDER BY avg_pm25 DESC
      """).show(false)

      // Query 3: Sensors by location

      println("\nQUERY 3: Sensors by Location")

      spark.sql("""
        SELECT
          location,
          COUNT(DISTINCT sensor_id) AS sensor_count,
          COUNT(*) AS reading_count,
          ROUND(AVG(temperature), 2) AS avg_temperature,
          ROUND(AVG(humidity), 2) AS avg_humidity
        FROM readings
        GROUP BY location
        ORDER BY reading_count DESC
      """).show(false)

      // Query 4: Pollution alerts

      println("\nQUERY 4: Pollution Alerts")

      spark.sql("""
        SELECT
          location,
          alert_type,
          COUNT(*) AS alert_count
        FROM alerts
        GROUP BY location, alert_type
        ORDER BY alert_count DESC
      """).show(false)

      // Query 5: Window statistics

      println("\nQUERY 5: Window Statistics")

      spark.sql("""
        SELECT
          window_start,
          window_end,
          location,
          reading_count,
          avg_pm25,
          avg_pm10,
          max_pm25,
          max_pm10
        FROM window_statistics
        ORDER BY window_start, location
      """).show(20, false)

      // Query 6: Alert percentage by location

      println("\nQUERY 6: Alert Percentage by Location")

      spark.sql("""
        SELECT
          r.location,
          COUNT(DISTINCT r.reading_id) AS total_readings,
          COUNT(DISTINCT a.alert_id) AS total_alerts,
          ROUND(
            COUNT(DISTINCT a.alert_id) * 100.0 /
            COUNT(DISTINCT r.reading_id),
            2
          ) AS alert_percentage
        FROM readings r
        LEFT JOIN alerts a
          ON r.reading_id = a.reading_id
        GROUP BY r.location
        ORDER BY alert_percentage DESC
      """).show(false)

      println("\nBATCH ANALYTICS COMPLETED SUCCESSFULLY!")

    } finally {
      spark.stop()
    }
  }
}