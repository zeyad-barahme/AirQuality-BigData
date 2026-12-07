
# AirQuality-BigData

## Real-Time Air Quality Monitoring and Analysis

A Big Data Engineering project for monitoring simulated air quality
sensor readings using Scala, Apache Kafka, Apache Spark,
MongoDB, and Bloom Filter.

**University:** An-Najah National University  
**Course:** Big Data Engineering  
**Instructor:** Dr. Hamed Abdelhaq  
**Semester:** Fall 2026

## Team Members

| Member | Responsibilities |
|--------|------------------|
| Zeyad (Leader) | Data Generator, Kafka Producer, GitHub and Integration |
| Mahmoud | Spark Structured Streaming, Windowing and Alerts |
| Shaimaa | Bloom Filter and Performance Evaluation |
| Sondos | MongoDB, Spark SQL and Dashboard |

## Technologies

- Java 17
- Scala 2.12.18
- Apache Spark 3.5.8
- Apache Kafka 3.9.2 (KRaft)
- SBT 1.10.7
- MongoDB Spark Connector 10.7.0
- MongoDB
- Git and GitHub

## Planned System Architecture

```text
Data Generator
      ↓
Kafka Producer
      ↓
Apache Kafka
      ↓
Spark Structured Streaming + Bloom Filter
      ↓
MongoDB
      ↓
Spark SQL and Dashboard
```

## Dataset

- 20,000 simulated readings
- 18,000 unique readings
- 2,000 duplicate readings (10%)
- 10 sensors
- 4 locations: Nablus, Jenin, Ramallah and Tulkarm

Each reading contains reading_id, sensor_id, location,
pm25, pm10, temperature, humidity and a UTC timestamp.

Sample data: `data/sample_readings.jsonl`

## Getting Started

Clone the repository:

```bash
git clone https://github.com/zeyad-barahme/AirQuality-BigData.git
cd AirQuality-BigData
```

Until the producer branch is merged into main, use:

```bash
git switch producer
```

Compile the project:

```bash
sbt compile
```

Generate sensor readings:

```bash
sbt "runMain producer.DataGenerator"
```

Configure and start Kafka using the
[Kafka Setup Guide](docs/kafka-setup.md).

Run the Kafka Producer:

```bash
sbt "runMain producer.KafkaProducerApp"
```

The producer generates a new dataset, saves it locally,
and sends the readings to Kafka. Each run appends new messages.

## Configuration

| Setting | Value |
|---------|-------|
| Kafka Server | localhost:9092 |
| Input Topic | air-quality-readings |
| Clean Topic (planned) | air-quality-clean |
| MongoDB URI | mongodb://localhost:27017 |
| Database | air_quality |

## Initial Test Results

| Metric | Result |
|--------|--------|
| Generated readings | 20,000 |
| Acknowledged Kafka messages | 20,000 |
| Sample messages consumed | 5 |
| Sending success rate | 100% |
| SBT execution time | 353 seconds |
| Approximate overall rate | 56.7 messages/sec |

## Project Status

- [x] Project setup
- [x] Data Generator
- [x] Kafka Setup
- [x] Kafka Producer
- [x] Producer and Consumer Testing
- [ ] Spark Streaming Integration
- [ ] Bloom Filter Evaluation
- [ ] MongoDB Integration
- [ ] Spark SQL and Batch Analysis
- [ ] Dashboard
- [ ] End-to-End Testing

## AI Assistance

ChatGPT was used to assist with implementation,
troubleshooting, explanations and documentation.
Team members review, test and understand their contributions.
