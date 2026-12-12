
package streaming

import common.ProjectConfig
import bloom.BloomStreamingDeduplicator
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

object ReadingProcessor {

  val columns: Seq[String] = Seq(
    "reading_id", "sensor_id", "location", "pm25", "pm10",
    "temperature", "humidity", "timestamp"
  )

  val schema: StructType = new StructType()
    .add("reading_id", StringType)
    .add("sensor_id", StringType)
    .add("location", StringType)
    .add("pm25", DoubleType)
    .add("pm10", DoubleType)
    .add("temperature", DoubleType)
    .add("humidity", DoubleType)
    .add("timestamp", StringType)

  def readFromKafka(spark: SparkSession, topic: String): DataFrame = {
    spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", ProjectConfig.KafkaBootstrapServers)
      .option("subscribe", topic)
      .option("startingOffsets", "earliest")
      .option("failOnDataLoss", "true")
      .load()
  }

  def readBatchFromKafka(spark: SparkSession, topic: String): DataFrame = {
    spark.read
      .format("kafka")
      .option("kafka.bootstrap.servers", ProjectConfig.KafkaBootstrapServers)
      .option("subscribe", topic)
      .option("startingOffsets", "earliest")
      .option("endingOffsets", "latest")
      .option("failOnDataLoss", "true")
      .load()
  }

  def parseReadings(raw: DataFrame): DataFrame = {
    raw.selectExpr("CAST(value AS STRING) AS json")
      .select(from_json(col("json"), schema).as("data"))
      .select("data.*")
      .withColumn(
        "timestamp",
        try_to_timestamp(
          col("timestamp"),
          lit("yyyy-MM-dd'T'HH:mm:ss[.SSSSSSSSS]XXX")
        )
      )
  }

  def cleanReadings(readings: DataFrame): DataFrame = {
    readings
      .withColumn("reading_id", trim(col("reading_id")))
      .withColumn("sensor_id", trim(col("sensor_id")))
      .withColumn("location", trim(col("location")))
      .na.drop("any", columns)
      .filter(
        (length(col("reading_id")) > 0) &&
          (length(col("sensor_id")) > 0) &&
          col("location").isin(ProjectConfig.Locations: _*) &&
          col("pm25").between(0.0, Double.MaxValue) &&
          col("pm10").between(0.0, Double.MaxValue) &&
          (abs(col("temperature")) <= Double.MaxValue) &&
          col("humidity").between(0.0, 100.0)
      )
      .select(columns.map(col): _*)
  }

  def removeDuplicates(readings: DataFrame): DataFrame = {
    if (readings.isStreaming) {
      // Stateful Bloom Filter with exact duplicate verification
      BloomStreamingDeduplicator.removeDuplicates(readings)
    } else {
      // Exact baseline for batch verification
      readings.dropDuplicates("reading_id")
    }
  }

  def prepareReadings(raw: DataFrame): DataFrame = {
    cleanReadings(parseReadings(raw))
  }

  def toKafkaRecords(readings: DataFrame): DataFrame = {
    readings.select(
      col("sensor_id").as("key"),
      to_json(
        struct(columns.map(col): _*),
        Map(
          "timestampFormat" -> "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX",
          "timeZone" -> "UTC"
        )
      ).as("value")
    )
  }
}
