package storage

import common.ProjectConfig
import streaming.{ReadingProcessor, AirQualityAnalytics}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.streaming.{StreamingQuery, Trigger}
import java.nio.file.Paths

object MongoDBStreamingApp {

  private def checkpoint(name: String): String = {
    Paths.get(
      System.getProperty("user.home"),
      ".airquality-bigdata",
      "mongo-storage-v1",
      name
    ).toAbsolutePath.normalize().toUri.toString
  }

  private def startReadings(
                             readings: DataFrame,
                             trigger: Trigger
                           ): StreamingQuery = {

    readings.writeStream
      .queryName("mongo_readings_alerts")
      .outputMode("append")
      .option(
        "checkpointLocation",
        checkpoint("readings_alerts")
      )
      .trigger(trigger)
      .foreachBatch { (batch: DataFrame, batchId: Long) =>

        batch.persist()

        try {
          MongoDBStorage.saveReadings(batch)

          val alerts =
            AirQualityAnalytics.pollutionAlerts(batch)

          MongoDBStorage.saveAlerts(alerts)

          println(
            s"Batch $batchId: Readings and alerts saved."
          )

        } finally {
          batch.unpersist()
        }
      }
      .start()
  }

  private def startStatistics(
                               readings: DataFrame,
                               trigger: Trigger
                             ): StreamingQuery = {

    val statistics =
      AirQualityAnalytics.windowStatistics(readings)

    statistics.writeStream
      .queryName("mongo_window_statistics")
      .outputMode("update")
      .option(
        "checkpointLocation",
        checkpoint("statistics")
      )
      .trigger(trigger)
      .foreachBatch { (batch: DataFrame, batchId: Long) =>

        MongoDBStorage.saveStatistics(batch)

        println(
          s"Batch $batchId: Window statistics saved."
        )
      }
      .start()
  }

  def main(args: Array[String]): Unit = {

    val mode = args.headOption.getOrElse("once")

    require(
      args.length <= 1 &&
        Set("once", "live").contains(mode),
      "Usage: MongoDBStreamingApp [once|live]"
    )

    val spark = SparkSession.builder()
      .appName("Air Quality MongoDB Streaming")
      .master("local[2]")
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.sql.shuffle.partitions", "4")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {

      val raw = ReadingProcessor.readFromKafka(
        spark,
        ProjectConfig.CleanKafkaTopic
      )

      val readings =
        ReadingProcessor.prepareReadings(raw)

      println(s"Running mode: $mode")
      println(s"MongoDB: ${ProjectConfig.MongoUri}")
      println(s"Database: ${ProjectConfig.DatabaseName}")
      println(s"Topic: ${ProjectConfig.CleanKafkaTopic}")

      if (mode == "once") {

        startReadings(
          readings,
          Trigger.AvailableNow()
        ).awaitTermination()

        startStatistics(
          readings,
          Trigger.AvailableNow()
        ).awaitTermination()

        println("Available data processed successfully.")

      } else {

        val trigger = Trigger.ProcessingTime("5 seconds")

        startReadings(readings, trigger)
        startStatistics(readings, trigger)

        println("MongoDB streaming is running...")

        spark.streams.awaitAnyTermination()
      }

    } finally {
      spark.streams.active.foreach(_.stop())
      spark.stop()
    }
  }
}