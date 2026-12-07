
# AirQuality-BigData

## Real-Time Air Quality Monitoring and Analysis

A Big Data Engineering course project that simulates air quality sensor readings, streams data through Apache Kafka, processes it using Apache Spark, detects duplicate readings using a Bloom Filter, and stores analytical results in MongoDB.

## Academic Information

- University: An-Najah National University
- Course: Big Data Engineering
- Instructor: Dr. Hamed Abdelhaq
- Semester: Fall 2026

## Project Objectives

- Simulate real-time air quality sensor readings.
- Stream sensor data using Apache Kafka.
- Process incoming data using Spark Structured Streaming.
- Detect duplicate readings using a Bloom Filter.
- Compare approximate and exact duplicate detection.
- Calculate window-based air quality statistics.
- Generate pollution alerts.
- Store processed data in MongoDB.
- Visualize analytical results.

## Team Members

| Member | Responsibilities |
|--------|------------------|
| Zeyad (Team Leader) | Data Generator, Kafka Producer, GitHub management and system integration |
| Mahmoud | Spark Structured Streaming, data cleaning, windowing, watermarking and alerts |
| Shaimaa | Bloom Filter, exact comparison, accuracy, memory and performance evaluation |
| Sondos | MongoDB, Spark SQL, batch processing and dashboard |

## System Architecture

```text
Simulated Air Quality Sensors
              |
              v
       Data Generator
              |
              v
       Kafka Producer
              |
              v
        Apache Kafka
              |
              v
  Spark Structured Streaming
              |
              v
   Bloom Filter Deduplication
              |
              v
  Window Statistics and Alerts
              |
              v
           MongoDB
              |
              v
    Spark SQL / Batch Analysis
              |
              v
          Dashboard
```

The diagram represents the planned end-to-end architecture.

## Technologies

| Technology | Version |
|------------|---------|
| Java | 17 |
| Scala | 2.12.18 |
| Apache Spark | 3.5.8 |
| Apache Kafka | 3.9.2 |
| SBT | 1.10.7 |
| MongoDB Spark Connector | 10.7.0 |
| MongoDB | To be documented |
| Kafka Mode | KRaft |

## Project Structure

```text
AirQuality-BigData/
├── src/main/scala/
│   ├── common/
│   │   ├── AirQualityReading.scala
│   │   └── ProjectConfig.scala
│   ├── producer/
│   │   ├── DataGenerator.scala
│   │   └── KafkaProducerApp.scala
│   ├── streaming/
│   ├── bloom/
│   ├── storage/
│   ├── analytics/
│   └── dashboard/
├── data/
│   └── sample_readings.jsonl
├── docs/
├── project/
│   └── build.properties
├── build.sbt
├── .gitignore
└── README.md
```

## Dataset Description

The dataset is generated synthetically using Scala.

- Total readings: 20,000
- Unique readings: 18,000
- Duplicate readings: 2,000
- Duplicate rate: 10%
- Number of sensors: 10
- Number of locations: 4

### Locations

- Nablus
- Jenin
- Ramallah
- Tulkarm

### Data Schema

| Field | Type | Description |
|-------|------|-------------|
| reading_id | String | Reading identifier |
| sensor_id | String | Sensor identifier |
| location | String | Sensor location |
| pm25 | Double | PM2.5 concentration (µg/m³) |
| pm10 | Double | PM10 concentration (µg/m³) |
| temperature | Double | Temperature in Celsius |
| humidity | Double | Relative humidity percentage |
| timestamp | String | ISO 8601 UTC event timestamp |

### Example Reading

```json
{
  "reading_id": "9df79e87-0a7b-4885-a712-d98bf61bc3c7",
  "sensor_id": "sensor-01",
  "location": "Nablus",
  "pm25": 17.33,
  "pm10": 83.87,
  "temperature": 27.0,
  "humidity": 51.95,
  "timestamp": "2026-12-06T15:34:16.124367800Z"
}
```

The readings represent simulated measurements, not actual air quality observations.

Every tenth record repeats the previous reading to support duplicate detection experiments.

## Getting Started

### 1. Prerequisites

Install the following tools:

- Java Development Kit 17
- SBT 1.10.7
- Git
- Apache Kafka 3.9.2
- Apache Spark 3.5.8
- MongoDB for the storage stage
- Visual Studio Code (recommended)

Verify Java and SBT:

```bash
java -version
sbt --version
```

Make sure JAVA_HOME points to JDK 17 and that its bin directory has priority in PATH.

### 2. Clone the Repository

```bash
git clone https://github.com/zeyad-barahme/AirQuality-BigData.git
cd AirQuality-BigData
```

During development, use the producer branch to access the tested producer implementation until it is merged into main.

```bash
git switch producer
```

Compile the project:

```bash
sbt compile
```

SBT resolves the project dependencies automatically.

## Apache Kafka Setup on Windows

The following instructions use Git Bash.

### 1. Download Kafka

Download Apache Kafka 3.9.2:

https://archive.apache.org/dist/kafka/3.9.2/kafka_2.12-3.9.2.tgz

Extract the archive into:

```text
C:\kafka
```

Alternatively, if the archive is in the Downloads directory:

```bash
mkdir -p /c/kafka
tar -xzf ~/Downloads/kafka_2.12-3.9.2.tgz -C /c/kafka --strip-components=1
```

### 2. Configure KRaft

Open the following configuration file:

```text
C:\kafka\config\kraft\server.properties
```

Set the following properties:

```properties
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@localhost:9093
listeners=PLAINTEXT://localhost:9092,CONTROLLER://localhost:9093
advertised.listeners=PLAINTEXT://localhost:9092,CONTROLLER://localhost:9093
log.dirs=C:/kafka/data
```

Keep the remaining default properties unchanged.

This configuration is intended for local development using a single Kafka broker and controller.

### 3. Generate a Cluster ID

```bash
cd /c/kafka
./bin/windows/kafka-storage.bat random-uuid
```

Copy the generated cluster identifier.

### 4. Format Kafka Storage

Replace YOUR_CLUSTER_ID with the generated identifier.

```bash
./bin/windows/kafka-storage.bat format -t YOUR_CLUSTER_ID -c config/kraft/server.properties
```

Storage formatting is required only during the initial setup. Do not format existing storage when restarting Kafka.

### 5. Start Kafka

Set the Kafka heap size to avoid the WMIC issue on newer Windows versions:

```bash
export KAFKA_HEAP_OPTS="-Xms512M -Xmx1G"
```

Start the server:

```bash
./bin/windows/kafka-server-start.bat config/kraft/server.properties
```

Keep this terminal running.

### 6. Create the Kafka Topic

Open a second Git Bash terminal:

```bash
cd /c/kafka
```

```bash
./bin/windows/kafka-topics.bat --create --topic air-quality-readings --bootstrap-server localhost:9092 --partitions 4 --replication-factor 1
```

This command is required only when the topic does not already exist.

Verify the topic:

```bash
./bin/windows/kafka-topics.bat --describe --topic air-quality-readings --bootstrap-server localhost:9092
```

## Running the Data Generator

From the project root directory:

```bash
sbt "runMain producer.DataGenerator"
```

Expected output:

```text
Total readings: 20000
Unique readings: 18000
Duplicate readings: 2000
Sensors: 10
Locations: 4
```

Generated dataset:

```text
data/air_quality_readings.jsonl
```

The complete generated dataset is excluded from Git.

A sample containing 100 readings is available at:

```text
data/sample_readings.jsonl
```

## Running the Kafka Producer

Ensure that the Kafka server is running and the topic exists.

From the project root directory:

```bash
sbt "runMain producer.KafkaProducerApp"
```

The producer:

- Generates 20,000 sensor readings.
- Saves the generated dataset locally.
- Converts readings into JSON messages.
- Uses sensor_id as the Kafka message key.
- Waits for message acknowledgments.
- Enables idempotent message delivery.
- Introduces a 10 ms delay between messages.
- Reports progress every 500 messages.

Intentional duplicate readings remain in the stream for Bloom Filter evaluation.

Expected final output:

```text
All readings sent successfully!
Total sent: 20000
Kafka Producer closed.
```

Each execution generates a new dataset and appends another set of messages to Kafka. The previous messages are not automatically deleted.

## Testing Kafka Consumer

Open another terminal:

```bash
cd /c/kafka
```

Consume five messages:

```bash
./bin/windows/kafka-console-consumer.bat --bootstrap-server localhost:9092 --topic air-quality-readings --from-beginning --max-messages 5
```

Check the latest partition offsets:

```bash
./bin/windows/kafka-get-offsets.bat --bootstrap-server localhost:9092 --topic air-quality-readings
```

## Initial Test Results

The producer and consumer were successfully tested on Windows using Java 17 and Kafka 3.9.2.

| Metric | Observed Result |
|--------|-----------------|
| Generated readings | 20,000 |
| Unique readings | 18,000 |
| Intentional duplicates | 2,000 |
| Successfully acknowledged messages | 20,000 |
| Sample messages consumed | 5 |
| Total latest offsets on the new topic | 20,000 |
| Total SBT execution time | 353 seconds |
| Approximate overall sending rate | 56.7 messages/second |

### Kafka Partition Distribution

| Partition | Latest Offset |
|-----------|---------------|
| 0 | 4,000 |
| 1 | 8,000 |
| 2 | 0 |
| 3 | 8,000 |
| Total | 20,000 |

The distribution is uneven because messages are partitioned using sensor identifiers as keys.

## Shared Configuration

| Setting | Value |
|---------|-------|
| Kafka Bootstrap Servers | localhost:9092 |
| Input Topic | air-quality-readings |
| Planned Clean Topic | air-quality-clean |
| MongoDB URI | mongodb://localhost:27017 |
| Database | air_quality |
| Readings Collection | readings |
| Alerts Collection | alerts |
| Statistics Collection | window_statistics |

Shared settings are defined in ProjectConfig.scala.

## Integration Notes

- Kafka is configured for local development.
- Each team member can run a local Kafka instance.
- localhost cannot be used to connect to Kafka running on another computer.
- Spark can use startingOffsets=earliest when starting a new streaming query to consume existing messages.
- Existing Spark checkpoints determine the offsets used when resuming a query.
- The generated timestamps represent simulated event times rather than actual message arrival times.
- Kafka preserves message order within each partition, not across all partitions.
- The full generated JSONL file should be used for exact comparisons with the corresponding producer run.

## Git Branches

| Branch | Owner |
|--------|-------|
| main | Integrated project |
| producer | Zeyad |
| streaming | Mahmoud |
| bloom-filter | Shaimaa |
| analytics-storage | Sondos |

Team members should commit their own contributions and submit pull requests for review before merging into main.

## Current Project Status

- [x] Repository and project structure
- [x] Shared data schema and configuration
- [x] Scala data generator
- [x] Kafka installation and configuration
- [x] Kafka topic creation
- [x] Scala Kafka producer
- [x] Producer and consumer testing
- [ ] Spark Structured Streaming integration
- [ ] Windowing and watermarking
- [ ] Bloom Filter integration and evaluation
- [ ] MongoDB storage integration
- [ ] Spark SQL analytical queries
- [ ] Dashboard
- [ ] End-to-end system testing
- [ ] Final report and demonstration

## Current Limitations

- Sensor readings are synthetic.
- Duplicate readings follow a predictable pattern.
- Kafka currently runs on a single local broker.
- The partition distribution is uneven.
- The producer prioritizes acknowledged delivery and controlled replay rather than maximum throughput.
- End-to-end integration has not yet been verified.

## References

- Apache Kafka Documentation:
  https://kafka.apache.org/39/

- Apache Spark Documentation:
  https://spark.apache.org/docs/3.5.8/

- Spark Kafka Integration:
  https://spark.apache.org/docs/3.5.8/structured-streaming-kafka-integration.html

- MongoDB Spark Connector:
  https://www.mongodb.com/docs/spark-connector/

## AI Assistance

AI tools, including ChatGPT, were used to assist with implementation, troubleshooting, explanations and documentation. Team members are responsible for reviewing, testing and understanding their contributions.

## Acknowledgment

Developed as part of the Big Data Engineering course at An-Najah National University under the supervision of Dr. Hamed Abdelhaq.
