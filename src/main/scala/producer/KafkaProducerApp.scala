
package producer

import common.ProjectConfig

import java.util.Properties

import org.apache.kafka.clients.producer.{
  KafkaProducer,
  ProducerRecord,
  ProducerConfig
}

import org.apache.kafka.common.serialization.StringSerializer

object KafkaProducerApp {

  // Create Kafka producer
  private def createProducer(): KafkaProducer[String, String] = {

    val props = new Properties()

    props.put(
      ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
      ProjectConfig.KafkaBootstrapServers
    )

    props.put(
      ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
      classOf[StringSerializer].getName
    )

    props.put(
      ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
      classOf[StringSerializer].getName
    )

    props.put(
      ProducerConfig.ACKS_CONFIG,
      "all"
    )

    props.put(
      ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG,
      "true"
    )

    props.put(
      ProducerConfig.CLIENT_ID_CONFIG,
      "air-quality-producer"
    )

    new KafkaProducer[String, String](props)
  }

  // Send one reading to Kafka
  private def sendReading(
                           producer: KafkaProducer[String, String],
                           reading: common.AirQualityReading
                         ): Unit = {

    val json = DataGenerator.toJson(reading)

    val record = new ProducerRecord[String, String](
      ProjectConfig.KafkaTopic,
      reading.sensor_id,
      json
    )

    producer.send(record).get()
  }

  // ==========================================
  // Original batch mode
  // ==========================================

  private def runBatch(
                        producer: KafkaProducer[String, String]
                      ): Unit = {

    val readings = DataGenerator.generateReadings()

    // Save original dataset for evaluation
    DataGenerator.saveToFile(readings)

    var sentCount = 0

    println("================================")
    println("Air Quality Kafka Producer")
    println("BATCH MODE")
    println("================================")

    println(s"Server: ${ProjectConfig.KafkaBootstrapServers}")
    println(s"Topic: ${ProjectConfig.KafkaTopic}")
    println(s"Total readings: ${readings.size}")

    readings.foreach { reading =>

      sendReading(producer, reading)

      sentCount += 1

      if (sentCount % 500 == 0) {
        println(
          s"Sent: $sentCount / ${readings.size}"
        )
      }

      Thread.sleep(10)
    }

    producer.flush()

    println("All batch readings sent successfully!")
    println(s"Total sent: $sentCount")
  }

  // ==========================================
  // NEW: Continuous live mode
  // ==========================================

  private def runLive(
                       producer: KafkaProducer[String, String]
                     ): Unit = {

    var sentCount = 0L

    println("================================")
    println("AIR QUALITY KAFKA PRODUCER")
    println("LIVE MODE")
    println("================================")

    println(s"Server: ${ProjectConfig.KafkaBootstrapServers}")
    println(s"Topic: ${ProjectConfig.KafkaTopic}")
    println("Interval: 1 second")
    println("Status: RUNNING")
    println("Press Ctrl+C to stop.")
    println("================================")

    while (!Thread.currentThread().isInterrupted) {

      val sensorIndex =
        (sentCount % ProjectConfig.TotalSensors).toInt

      val reading =
        DataGenerator.generateLiveReading(sensorIndex)

      sendReading(producer, reading)

      sentCount += 1

      if (sentCount % 5 == 0) {

        println(
          s"Live readings sent: $sentCount | " +
            s"Sensor: ${reading.sensor_id} | " +
            s"Location: ${reading.location} | " +
            s"PM2.5: ${reading.pm25} | " +
            s"Time: ${reading.timestamp}"
        )
      }

      try {
        Thread.sleep(1000)
      } catch {
        case _: InterruptedException =>
          Thread.currentThread().interrupt()
      }
    }

    producer.flush()
  }

  // ==========================================
  // Main
  // ==========================================

  def main(args: Array[String]): Unit = {

    val liveMode =
      args.headOption.exists(_.equalsIgnoreCase("live"))

    val producer = createProducer()

    try {

      if (liveMode) {
        runLive(producer)
      } else {
        runBatch(producer)
      }

    } finally {

      producer.close()

      println("Kafka Producer closed.")
    }
  }
}
