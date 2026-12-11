package streaming

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

object AirQualityAnalytics {

  val WindowDuration = "5 minutes"
  val WatermarkDelay = "10 minutes"
  val PM25Threshold = 75.0
  val PM10Threshold = 150.0

  def windowStatistics(readings: DataFrame): DataFrame = {
    val events = if (readings.isStreaming) {
      readings.withWatermark("timestamp", WatermarkDelay)
    } else {
      readings
    }

    events
      .groupBy(window(col("timestamp"), WindowDuration), col("location"))
      .agg(
        count(lit(1)).as("reading_count"),
        round(avg("pm25"), 2).as("avg_pm25"),
        round(avg("pm10"), 2).as("avg_pm10"),
        round(avg("temperature"), 2).as("avg_temperature"),
        round(avg("humidity"), 2).as("avg_humidity"),
        max("pm25").as("max_pm25"),
        max("pm10").as("max_pm10")
      )
      .select(
        col("window.start").as("window_start"),
        col("window.end").as("window_end"),
        col("location"),
        col("reading_count"),
        col("avg_pm25"),
        col("avg_pm10"),
        col("avg_temperature"),
        col("avg_humidity"),
        col("max_pm25"),
        col("max_pm10")
      )
  }

  def pollutionAlerts(readings: DataFrame): DataFrame = {
    val highPM25 = col("pm25") >= PM25Threshold
    val highPM10 = col("pm10") >= PM10Threshold

    readings
      .filter(highPM25 || highPM10)
      .withColumn("alert_id", col("reading_id"))
      .withColumn(
        "alert_type",
        when(highPM25 && highPM10, "HIGH_PM25_AND_PM10")
          .when(highPM25, "HIGH_PM25")
          .otherwise("HIGH_PM10")
      )
      .select(
        col("alert_id"),
        col("reading_id"),
        col("sensor_id"),
        col("location"),
        col("timestamp"),
        col("pm25"),
        col("pm10"),
        col("temperature"),
        col("humidity"),
        col("alert_type")
      )
  }
}
