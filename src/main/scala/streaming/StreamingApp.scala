package streaming

import common.ProjectConfig
import java.nio.file.Paths
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.streaming.{StreamingQuery, Trigger}

object StreamingApp {

  private def checkpoint(name: String): String = {
    Paths.get(
      System.getProperty("user.home"),
      ".airquality-bigdata",
      "streaming-bloom-v1",
      name
    ).toAbsolutePath.normalize().toUri.toString
  }
  private def startCleaning(spark: SparkSession, trigger: Trigger): StreamingQuery = {
    val raw = ReadingProcessor.readFromKafka(spark, ProjectConfig.KafkaTopic)
    val valid = ReadingProcessor.prepareReadings(raw)
    val unique = ReadingProcessor.removeDuplicates(valid)

    ReadingProcessor.toKafkaRecords(unique).writeStream
      .queryName("clean_readings")
      .format("kafka")
      .option("kafka.bootstrap.servers", ProjectConfig.KafkaBootstrapServers)
      .option("topic", ProjectConfig.CleanKafkaTopic)
      .option("checkpointLocation", checkpoint("clean"))
      .outputMode("append")
      .trigger(trigger)
      .start()
  }

  private def cleanInput(spark: SparkSession): DataFrame = {
    ReadingProcessor.prepareReadings(
      ReadingProcessor.readFromKafka(spark, ProjectConfig.CleanKafkaTopic)
    )
  }

  private def startStatistics(readings: DataFrame, trigger: Trigger): StreamingQuery = {
    AirQualityAnalytics.windowStatistics(readings).writeStream
      .queryName("window_statistics")
      .format("console")
      .outputMode("update")
      .option("checkpointLocation", checkpoint("statistics"))
      .option("truncate", "false")
      .option("numRows", "20")
      .trigger(trigger)
      .start()
  }

  private def startAlerts(readings: DataFrame, trigger: Trigger): StreamingQuery = {
    AirQualityAnalytics.pollutionAlerts(readings).writeStream
      .queryName("pollution_alerts")
      .format("console")
      .outputMode("append")
      .option("checkpointLocation", checkpoint("alerts"))
      .option("truncate", "false")
      .option("numRows", "10")
      .trigger(trigger)
      .start()
  }

  private def awaitAndReport(query: StreamingQuery): Unit = {
    query.awaitTermination()
    val progress = query.recentProgress
    println(s"Query completed: ${query.name}")
    println(s"Input rows in recent batches: ${progress.map(_.numInputRows).sum}")
    progress.foreach { batch =>
      println(s"Batch ${batch.batchId}: input=${batch.numInputRows}, eventTime=${batch.eventTime}")
    }
  }

  def main(args: Array[String]): Unit = {
    val mode = args.headOption.getOrElse("live")
    require(args.length <= 1 && Set("once", "live", "analytics-once", "analytics-live", "verify").contains(mode),
      "Usage: streaming.StreamingApp [once|live|analytics-once|analytics-live|verify]")

    val spark = SparkSession.builder()
      .appName("Air Quality Streaming")
      .master("local[2]")
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.sql.shuffle.partitions", "4")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {
      println(s"Streaming mode: $mode")
      println(s"Kafka: ${ProjectConfig.KafkaBootstrapServers}")
      println(s"Input topic: ${ProjectConfig.KafkaTopic}")
      println(s"Clean topic: ${ProjectConfig.CleanKafkaTopic}")
      println(s"Checkpoint root: ${checkpoint("")}")

      mode match {
        case "once" | "analytics-once" =>
          if (mode == "once") {
            println("Cleaning input readings...")
            awaitAndReport(startCleaning(spark, Trigger.AvailableNow()))
          }
          val readings = cleanInput(spark)
          readings.printSchema()
          println("Window statistics:")
          awaitAndReport(startStatistics(readings, Trigger.AvailableNow()))
          println("Pollution alerts:")
          awaitAndReport(startAlerts(readings, Trigger.AvailableNow()))
          println("Available data processed successfully.")

        case "live" | "analytics-live" =>
          val trigger = Trigger.ProcessingTime("5 seconds")
          if (mode == "live") {
            startCleaning(spark, trigger)
          }
          val readings = cleanInput(spark)
          startStatistics(readings, trigger)
          startAlerts(readings, trigger)
          println("Streaming queries are running. Stop the application to exit.")
          spark.streams.awaitAnyTermination()

        case "verify" =>
          StreamingCheck.run(spark)
      }
    } finally {
      spark.streams.active.foreach(_.stop())
      spark.stop()
    }
  }
}
