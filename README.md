# AirQuality-BigData

## Real-Time Air Quality Monitoring and Analysis

A Big Data Engineering project for monitoring simulated air quality
sensor readings using Scala, Apache Kafka, Apache Spark, MongoDB,
and a hybrid Bloom Filter.

**University:** An-Najah National University  
**Course:** Big Data Engineering  
**Instructor:** Dr. Hamed Abdelhaq  
**Semester:** Fall 2026

## Team Members

| Member | Student ID | Responsibilities |
|--------|------------|------------------|
| Zeyad Barahme (Leader) | 12218555 | Data Generator, Kafka Producer, GitHub and Integration |
| Mahmoud Abd AlQader | 12217694 | Spark Structured Streaming, Windowing and Alerts |
| Shaimaa Teryaqi | 12324759 | Bloom Filter and Performance Evaluation |
| Sondos Adawi | 12324130 | MongoDB, Spark SQL and Dashboard |

## Technologies

- Java 17
- Scala 2.12.18
- Apache Spark 3.5.8
- Apache Kafka 3.9.2 (KRaft)
- SBT 1.10.7
- MongoDB Spark Connector 10.7.0
- MongoDB
- Git and GitHub

## System Architecture

```text
Data Generator
      |
Kafka Producer
      |
Kafka (raw input topic)
      |
Spark Structured Streaming (parsing and validation)
      |
Hybrid Bloom Filter (exact duplicate verification)
      |
Kafka (clean topic)
      |-------------------------------|
Streaming analytics (console)    MongoDB Streaming
                                 (readings, alerts, statistics)
                                      |
                                 Spark SQL and HTML Dashboard
```

Spark calculates five-minute statistics by location and generates
pollution alerts. The hybrid Bloom Filter checks possible duplicates
against an exact set of reading IDs. MongoDB stores readings, alerts
and window statistics using stable document IDs and upserts.

## Dataset

- 20,000 simulated readings per producer run
- 18,000 unique readings
- 2,000 duplicate readings (10%)
- 10 sensors
- 4 locations: Nablus, Jenin, Ramallah and Tulkarm

Each reading contains reading_id, sensor_id, location,
pm25, pm10, temperature, humidity and a UTC timestamp.

Sample data: `data/sample_readings.jsonl`

The data is simulated; it does not represent measured air quality.

## Getting Started

Clone the repository and use the `main` branch:

```bash
git clone https://github.com/zeyad-barahme/AirQuality-BigData.git
cd AirQuality-BigData
git switch main
```

1. Configure and start Kafka and create the input and clean topics using the [Kafka Setup Guide](docs/kafka-setup.md).
2. Start the local MongoDB server.
3. Open the project in IntelliJ IDEA with Java 17, and configure the sbt Shell using the [Streaming Setup Guide](docs/streaming-setup.md).
4. For a new end-to-end test, use empty input and clean topics, fresh matching checkpoints, and empty project collections in MongoDB. Do not delete existing test data or reuse checkpoints with different topics.

Run the following commands separately in the configured sbt Shell:

```scala
compile
runMain producer.KafkaProducerApp
runMain streaming.StreamingApp once
runMain streaming.StreamingApp verify
runMain storage.MongoDBStreamingApp once
runMain analytics.BatchAnalytics
runMain dashboard.DashboardApp
```

The producer generates a new dataset, saves it to
`data/air_quality_readings.jsonl`, and sends it to Kafka. Each run
appends messages and replaces the local generated file. Do not run it
again when checking a restart with no new data.

The HTML dashboard is generated at:

```text
~/.airquality-bigdata/dashboard/air-quality-dashboard.html
```

The dashboard is a batch snapshot of MongoDB, not an automatically
refreshing live page. Regenerate it to display new stored data.
For continuous streaming modes, see the Streaming Setup Guide.

## Configuration

| Setting | Value |
|---------|-------|
| Kafka Server | localhost:9092 |
| Input Topic | air-quality-readings |
| Clean Topic | air-quality-clean |
| MongoDB URI | mongodb://localhost:27017 |
| Database | air_quality |
| Collections | readings, alerts, window_statistics |
| Window / watermark | 5 minutes / 10 minutes |

The input and clean topics can be overridden through
`AIR_QUALITY_INPUT_TOPIC` and `AIR_QUALITY_CLEAN_TOPIC`.
Checkpoint directories and the MongoDB database are fixed in the current
code; keep each test's topics, checkpoints and database consistent.

## Initial Producer Test Results

| Metric | Result |
|--------|--------|
| Generated readings | 20,000 |
| Acknowledged Kafka messages | 20,000 |
| Sample messages consumed | 5 |
| Sending success rate | 100% |
| SBT execution time | 353 seconds |
| Approximate overall rate | 56.7 messages/sec |

## Integrated Test Results

The merged project was tested locally on Windows 11 on December 12, 2026
(commit `dc88d8e`) using isolated Kafka topics.

| Metric | Result |
|--------|-------:|
| Input readings | 20,000 |
| Invalid readings | 0 |
| Duplicates removed | 2,000 |
| Unique clean readings | 18,000 |
| Missing expected readings | 0 |
| Unexpected or repeated readings | 0 |
| MongoDB readings | 18,000 |
| Pollution alerts | 1,789 |
| Location/window groups | 272 |
| Spark SQL queries completed | 6 |

The HTML dashboard was generated and checked against the SQL results.
A normal restart of both streaming applications completed successfully
without new input, and the Kafka verification results remained unchanged.
Abrupt-failure recovery and a continuous end-to-end live run were not
verified in this integrated test.

## Documentation

- [Kafka Setup Guide](docs/kafka-setup.md)
- [Streaming Setup and Integrated Test Results](docs/streaming-setup.md)
- [Bloom Filter Evaluation](docs/bloom-filter-results.md)

## Project Status

- [x] Project setup
- [x] Data Generator
- [x] Kafka Setup
- [x] Kafka Producer
- [x] Producer and Consumer Testing
- [x] Spark Streaming Integration
- [x] Bloom Filter Evaluation and Integration
- [x] MongoDB Integration
- [x] Spark SQL and Batch Analysis
- [x] Dashboard
- [x] Local End-to-End Testing (once mode)

## AI Assistance

ChatGPT was used to assist with implementation,
troubleshooting, explanations and documentation.
Team members review, test and understand their contributions.
