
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

  def main(args: Array[String]): Unit = {

    // Kafka producer configuration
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

    // Generate sensor readings
    val readings = DataGenerator.generateReadings()

    // Save the same dataset for evaluation
    DataGenerator.saveToFile(readings)

    val producer =
      new KafkaProducer[String, String](props)

    var sentCount = 0

    println("================================")
    println("Air Quality Kafka Producer")
    println("================================")

    println(
      s"Server: ${ProjectConfig.KafkaBootstrapServers}"
    )

    println(
      s"Topic: ${ProjectConfig.KafkaTopic}"
    )

    println(
      s"Total readings: ${readings.size}"
    )

    println("Sending readings...")

    try {

      readings.foreach { reading =>

        // Convert reading to JSON
        val json = DataGenerator.toJson(reading)

        // Create Kafka message
        val record = new ProducerRecord[String, String](
          ProjectConfig.KafkaTopic,
          reading.sensor_id,
          json
        )

        // Send and wait for acknowledgment
        producer.send(record).get()

        sentCount += 1

        if (sentCount % 500 == 0) {
          println(
            s"Sent: $sentCount / ${readings.size}"
          )
        }

        // Simulate controlled data arrival
        Thread.sleep(10)
      }

      producer.flush()

      println("================================")
      println("All readings sent successfully!")
      println(s"Total sent: $sentCount")
      println("================================")

    } finally {

      producer.close()

      println("Kafka Producer closed.")
    }
  }
}
