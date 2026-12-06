package common

case class AirQualityReading(
    reading_id: String,
    sensor_id: String,
    location: String,
    pm25: Double,
    pm10: Double,
    temperature: Double,
    humidity: Double,
    timestamp: String
)