
# Apache Kafka Setup Guide

## Requirements

- Windows
- Java 17
- Apache Kafka 3.9.2
- Git Bash

## 1. Download Kafka

https://archive.apache.org/dist/kafka/3.9.2/kafka_2.12-3.9.2.tgz

Extract Kafka into C:\kafka:

```bash
mkdir -p /c/kafka
tar -xzf ~/Downloads/kafka_2.12-3.9.2.tgz -C /c/kafka --strip-components=1
```

## 2. Configure KRaft

Open `C:\kafka\config\kraft\server.properties`.

Set the following properties:

```properties
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@localhost:9093
listeners=PLAINTEXT://localhost:9092,CONTROLLER://localhost:9093
advertised.listeners=PLAINTEXT://localhost:9092,CONTROLLER://localhost:9093
log.dirs=C:/kafka/data
```

Keep the remaining default settings unchanged.

## 3. Initialize Kafka Storage

```bash
cd /c/kafka
./bin/windows/kafka-storage.bat random-uuid
```

Replace YOUR_CLUSTER_ID with the generated identifier:

```bash
./bin/windows/kafka-storage.bat format -t YOUR_CLUSTER_ID -c config/kraft/server.properties
```

This step is required only once.
Do not format existing storage when restarting Kafka.

## 4. Start Kafka

Verify Java:

```bash
java -version
```

Set the heap size to avoid the WMIC issue on Windows:

```bash
cd /c/kafka
export KAFKA_HEAP_OPTS="-Xms512M -Xmx1G"
./bin/windows/kafka-server-start.bat config/kraft/server.properties
```

Keep the server terminal running.

## 5. Create Kafka Topic

Open a second terminal:

```bash
cd /c/kafka
./bin/windows/kafka-topics.bat --create --topic air-quality-readings --bootstrap-server localhost:9092 --partitions 4 --replication-factor 1
```

Create the topic only if it does not already exist.

Verify the topic:

```bash
./bin/windows/kafka-topics.bat --describe --topic air-quality-readings --bootstrap-server localhost:9092
```

## 6. Run the Producer

From the project root:

```bash
sbt "runMain producer.KafkaProducerApp"
```

## 7. Test the Consumer

```bash
cd /c/kafka
./bin/windows/kafka-console-consumer.bat --bootstrap-server localhost:9092 --topic air-quality-readings --from-beginning --max-messages 5
```

Check partition offsets:

```bash
./bin/windows/kafka-get-offsets.bat --bootstrap-server localhost:9092 --topic air-quality-readings
```

## 8. Observed Partition Distribution

| Partition | Latest Offset |
|-----------|---------------|
| 0 | 4000 |
| 1 | 8000 |
| 2 | 0 |
| 3 | 8000 |
| Total | 20000 |

The distribution is uneven because sensor_id is used
as the Kafka message key.

## Integration Notes

- Kafka runs locally on localhost:9092.
- Each team member can run a local Kafka instance.
- New Spark streaming queries can use startingOffsets=earliest.
- Existing checkpoints determine offsets when resuming queries.
- Each producer run generates new data and appends messages.
- The generated dataset is saved locally for exact comparisons.
- Timestamps represent simulated event times.
- Duplicate readings are intentionally preserved.

## Stop Kafka

Press Ctrl+C in the Kafka server terminal.

Do not delete or reformat C:\kafka\data.

## References

- https://kafka.apache.org/39/
- https://spark.apache.org/docs/3.5.8/
