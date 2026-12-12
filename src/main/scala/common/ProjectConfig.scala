
package common

object ProjectConfig {

  val KafkaBootstrapServers = "localhost:9092"

  val KafkaTopic = sys.env.getOrElse(
    "AIR_QUALITY_INPUT_TOPIC",
    "air-quality-readings"
  )

  val CleanKafkaTopic = sys.env.getOrElse(
    "AIR_QUALITY_CLEAN_TOPIC",
    "air-quality-clean"
  )

  val MongoUri = "mongodb://localhost:27017"

  val DatabaseName = "air_quality"

  val ReadingsCollection = "readings"

  val AlertsCollection = "alerts"

  val StatisticsCollection = "window_statistics"

  val TotalReadings = 20000

  val TotalSensors = 10

  val Locations = Seq(
    "Nablus",
    "Jenin",
    "Ramallah",
    "Tulkarm"
  )
}
