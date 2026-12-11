package streaming

import common.ProjectConfig
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

object StreamingCheck {

  private def mismatchCounts(expected: DataFrame, actual: DataFrame): (Long, Long) = {
    val fields = ReadingProcessor.columns.map(col)

    val differences = expected.select(fields: _*)
      .withColumn("delta", lit(1L))
      .unionByName(actual.select(fields: _*).withColumn("delta", lit(-1L)))
      .groupBy(fields: _*)
      .agg(sum("delta").as("balance"))

    val result = differences.agg(
      coalesce(sum(when(col("balance") > 0L, col("balance")).otherwise(lit(0L))), lit(0L)),
      coalesce(sum(when(col("balance") < 0L, -col("balance")).otherwise(lit(0L))), lit(0L))
    ).first()

    (result.getLong(0), result.getLong(1))
  }

  private def checkSample(spark: SparkSession): Unit = {
    import spark.implicits._

    val first = """{"reading_id":"R1","sensor_id":"sensor-01","location":"Nablus","pm25":20.0,"pm10":40.0,"temperature":25.0,"humidity":50.0,"timestamp":"2026-12-11T10:01:00.123456789Z"}"""
    val second = """{"reading_id":"R2","sensor_id":"sensor-01","location":"Nablus","pm25":80.0,"pm10":150.0,"temperature":25.0,"humidity":50.0,"timestamp":"2026-12-11T10:02:00Z"}"""

    val raw = Seq(
      first,
      first,
      second,
      first.replace("R1", "R3").replace("20.0", "-1.0"),
      first.replace("R1", "R4").replace("2026-12-11T10:01:00.123456789Z", "invalid"),
      first.replace("R1", "R5").replace("50.0", "101.0"),
      first.replace("R1", "R6").replace("Nablus", "Unknown"),
      first.replace("R1", "R7").replace("sensor-01", " "),
      "not json"
    ).toDF("value")

    val valid = ReadingProcessor.prepareReadings(raw)
    val unique = ReadingProcessor.removeDuplicates(valid)
    assert(valid.count() == 3L, "Sample validation failed")
    assert(unique.count() == 2L, "Sample deduplication failed")

    val stats = AirQualityAnalytics.windowStatistics(unique).collect()
    assert(stats.length == 1, "Expected one location/window")
    assert(stats.head.getAs[Long]("reading_count") == 2L)
    assert(stats.head.getAs[Double]("avg_pm25") == 50.0)
    assert(stats.head.getAs[Double]("avg_pm10") == 95.0)

    val alerts = AirQualityAnalytics.pollutionAlerts(unique).collect()
    assert(alerts.length == 1, "Expected one pollution alert")
    assert(alerts.head.getAs[String]("alert_type") == "HIGH_PM25_AND_PM10")

    val roundTrip = ReadingProcessor.prepareReadings(ReadingProcessor.toKafkaRecords(unique))
    val (roundTripMissing, roundTripUnexpected) = mismatchCounts(unique, roundTrip)
    assert(roundTripMissing == 0L, "JSON round-trip lost data")
    assert(roundTripUnexpected == 0L, "JSON round-trip changed data")

    val firstReading = unique.filter(col("reading_id") === "R1")
    assert(mismatchCounts(unique, unique.unionByName(firstReading)) == (0L, 1L),
      "Verification failed to detect a repeated reading")
    assert(mismatchCounts(unique, unique.filter(col("reading_id") =!= "R1")) == (1L, 0L),
      "Verification failed to detect a missing reading")
    val changed = unique.withColumn("pm25",
      when(col("reading_id") === "R1", col("pm25") + 1.0).otherwise(col("pm25")))
    assert(mismatchCounts(unique, changed) == (1L, 1L),
      "Verification failed to detect a modified reading")
    println("Sample validation, deduplication, window calculations, alerts and JSON round-trip passed.")
  }

  def run(spark: SparkSession): Unit = {
    checkSample(spark)

    val raw = ReadingProcessor.readBatchFromKafka(spark, ProjectConfig.KafkaTopic).cache()
    val valid = ReadingProcessor.prepareReadings(raw).cache()
    val expected = ReadingProcessor.removeDuplicates(valid).cache()
    val cleanRaw = ReadingProcessor.readBatchFromKafka(spark, ProjectConfig.CleanKafkaTopic).cache()
    val actual = ReadingProcessor.prepareReadings(cleanRaw).cache()

    try {
      val inputCount = raw.count()
      val validCount = valid.count()
      val expectedCount = expected.count()
      val outputCount = cleanRaw.count()
      val actualCount = actual.count()
      val uniqueCount = actual.select("reading_id").distinct().count()
      val (missing, unexpected) = mismatchCounts(expected, actual)
      val alerts = AirQualityAnalytics.pollutionAlerts(actual)
      val stats = AirQualityAnalytics.windowStatistics(actual)

      println("================================")
      println("Air Quality Streaming Verification")
      println("================================")
      println(s"Input readings: $inputCount")
      println(s"Valid input readings: $validCount")
      println(s"Invalid input readings: ${inputCount - validCount}")
      println(s"Input duplicates: ${validCount - expectedCount}")
      println(s"Expected unique readings: $expectedCount")
      println(s"Clean topic messages: $outputCount")
      println(s"Valid clean readings: $actualCount")
      println(s"Unique clean IDs: $uniqueCount")
      println(s"Missing expected readings: $missing")
      println(s"Unexpected or repeated readings: $unexpected")
      println(s"Pollution alerts: ${alerts.count()}")
      println(s"Location/window groups: ${stats.count()}")

      assert(expectedCount > 0L, "Input topic has no valid readings")
      assert(outputCount == actualCount, "Invalid messages in clean topic")
      assert(actualCount == uniqueCount, "Duplicate IDs in clean topic")
      assert(missing == 0L && unexpected == 0L, "Clean topic differs from expected input")
      assert(stats.agg(sum("reading_count")).first().getLong(0) == actualCount,
        "Window counts do not cover the clean dataset")

      stats.orderBy("window_start", "location").show(10, truncate = false)
      alerts.orderBy("timestamp", "reading_id").show(5, truncate = false)
      println("All verification checks passed.")
    } finally {
      actual.unpersist()
      cleanRaw.unpersist()
      expected.unpersist()
      valid.unpersist()
      raw.unpersist()
    }
  }
}
