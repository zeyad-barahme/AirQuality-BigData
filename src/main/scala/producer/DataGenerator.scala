
package producer

import common.{AirQualityReading, ProjectConfig}

import java.time.Instant
import java.util.UUID
import java.util.Locale
import java.nio.file.{Files, Paths}
import java.nio.charset.StandardCharsets

import scala.util.Random
import scala.collection.mutable.ArrayBuffer

object DataGenerator {

  private val random = new Random()

  private def round(value: Double): Double = {
    math.round(value * 100.0) / 100.0
  }

  // Generate a sensor ID
  private def sensorId(sensorIndex: Int): String = {
    String.format(
      Locale.ROOT,
      "sensor-%02d",
      Int.box(sensorIndex + 1)
    )
  }

  // Generate random pollution measurements
  private def generateMeasurements(): (Double, Double, Double, Double) = {

    val highPollution = random.nextDouble() < 0.10

    val pm25 = round(
      if (highPollution)
        75 + random.nextDouble() * 125
      else
        5 + random.nextDouble() * 45
    )

    val pm10 = round(
      pm25 + random.nextDouble() * 80
    )

    val temperature = round(
      10 + random.nextDouble() * 25
    )

    val humidity = round(
      30 + random.nextDouble() * 60
    )

    (pm25, pm10, temperature, humidity)
  }

  // ==========================================
  // NEW: Generate one real-time sensor reading
  // ==========================================

  def generateLiveReading(
                           sensorIndex: Int
                         ): AirQualityReading = {

    require(
      sensorIndex >= 0 &&
        sensorIndex < ProjectConfig.TotalSensors,
      "Invalid sensor index"
    )

    val location = ProjectConfig.Locations(
      sensorIndex % ProjectConfig.Locations.size
    )

    val measurements = generateMeasurements()

    AirQualityReading(
      reading_id = UUID.randomUUID().toString,
      sensor_id = sensorId(sensorIndex),
      location = location,
      pm25 = measurements._1,
      pm10 = measurements._2,
      temperature = measurements._3,
      humidity = measurements._4,
      timestamp = Instant.now().toString
    )
  }

  // ==========================================
  // Original batch dataset - unchanged behavior
  // ==========================================

  def generateReadings(): Vector[AirQualityReading] = {

    val readings = ArrayBuffer.empty[AirQualityReading]

    val startTime = Instant.now()
      .minusSeconds(ProjectConfig.TotalReadings.toLong)

    var uniqueCount = 0

    for (i <- 0 until ProjectConfig.TotalReadings) {

      // Repeat one reading every 10 records
      if ((i + 1) % 10 == 0) {

        readings += readings.last

      } else {

        val sensorIndex =
          uniqueCount % ProjectConfig.TotalSensors

        val location = ProjectConfig.Locations(
          sensorIndex % ProjectConfig.Locations.size
        )

        val measurements = generateMeasurements()

        val reading = AirQualityReading(
          reading_id = UUID.randomUUID().toString,
          sensor_id = sensorId(sensorIndex),
          location = location,
          pm25 = measurements._1,
          pm10 = measurements._2,
          temperature = measurements._3,
          humidity = measurements._4,
          timestamp = startTime.plusSeconds(i.toLong).toString
        )

        readings += reading

        uniqueCount += 1
      }
    }

    readings.toVector
  }

  // Convert reading to JSON
  def toJson(reading: AirQualityReading): String = {

    s"""{"reading_id":"${reading.reading_id}","sensor_id":"${reading.sensor_id}","location":"${reading.location}","pm25":${reading.pm25},"pm10":${reading.pm10},"temperature":${reading.temperature},"humidity":${reading.humidity},"timestamp":"${reading.timestamp}"}"""
  }

  // Save generated batch readings
  def saveToFile(
                  readings: Seq[AirQualityReading]
                ): Unit = {

    val path = Paths.get(
      "data/air_quality_readings.jsonl"
    )

    Files.createDirectories(path.getParent)

    val writer = Files.newBufferedWriter(
      path,
      StandardCharsets.UTF_8
    )

    try {

      readings.foreach { reading =>
        writer.write(toJson(reading))
        writer.newLine()
      }

    } finally {
      writer.close()
    }
  }

  // Original batch generator entry point
  def main(args: Array[String]): Unit = {

    val readings = generateReadings()

    val uniqueReadings =
      readings.map(_.reading_id).distinct.size

    val duplicateReadings =
      readings.size - uniqueReadings

    saveToFile(readings)

    println("================================")
    println("Air Quality Data Generator")
    println("================================")

    println(s"Total readings: ${readings.size}")
    println(s"Unique readings: $uniqueReadings")
    println(s"Duplicate readings: $duplicateReadings")
    println(s"Sensors: ${readings.map(_.sensor_id).distinct.size}")
    println(s"Locations: ${readings.map(_.location).distinct.size}")

    println("================================")
    println("Data saved successfully!")
    println("File: data/air_quality_readings.jsonl")
  }
}
