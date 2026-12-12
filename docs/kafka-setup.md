# Apache Kafka Setup Guide

## Requirements

- Windows
- Java 17
- Apache Kafka 3.9.2
- Git Bash or PowerShell

## 1. Download Kafka

https://archive.apache.org/dist/kafka/3.9.2/kafka_2.12-3.9.2.tgz

Extract Kafka into C:\kafka using Git Bash:

```bash
mkdir -p /c/kafka
tar -xzf ~/Downloads/kafka_2.12-3.9.2.tgz -C /c/kafka --strip-components=1
```

## 2. Configure KRaft

Open `C:\kafka\config\kraft\server.properties`.

Set the following properties for the project's local Kafka instance:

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

Verify Java 17 is active:

```bash
java -version
```

Set the heap size to avoid the WMIC issue on Windows:

```bash
cd /c/kafka
export KAFKA_HEAP_OPTS="-Xms512M -Xmx1G"
./bin/windows/kafka-server-start.bat config/kraft/server.properties
```

Alternatively, in PowerShell (with Java 17 active):

```powershell
$env:KAFKA_HEAP_OPTS = "-Xms512M -Xmx1G"
cd C:\kafka
.\bin\windows\kafka-server-start.bat config/kraft/server.properties
```

Keep the server terminal running. Do not start a second Kafka instance
on the same ports if the server is already running.

## 5. Create Kafka Topics

Open a second terminal. Both the raw input topic and the clean output
topic use four partitions and a replication factor of one.

```bash
cd /c/kafka
./bin/windows/kafka-topics.bat --create --if-not-exists --topic air-quality-readings --bootstrap-server localhost:9092 --partitions 4 --replication-factor 1
./bin/windows/kafka-topics.bat --create --if-not-exists --topic air-quality-clean --bootstrap-server localhost:9092 --partitions 4 --replication-factor 1
```

Verify the topics:

```bash
./bin/windows/kafka-topics.bat --describe --topic air-quality-readings --bootstrap-server localhost:9092
./bin/windows/kafka-topics.bat --describe --topic air-quality-clean --bootstrap-server localhost:9092
```

### Isolated Test Topics

For the December 12 integrated test, two separate topics were created in
PowerShell to preserve the previous test data:

```powershell
cd C:\kafka
.\bin\windows\kafka-topics.bat --create --if-not-exists --topic air-quality-e2e-input --bootstrap-server localhost:9092 --partitions 4 --replication-factor 1
.\bin\windows\kafka-topics.bat --create --if-not-exists --topic air-quality-e2e-clean --bootstrap-server localhost:9092 --partitions 4 --replication-factor 1
```

Check that both topics are empty before the first producer run:

```powershell
.\bin\windows\kafka-get-offsets.bat --bootstrap-server localhost:9092 --topic air-quality-e2e-input
.\bin\windows\kafka-get-offsets.bat --bootstrap-server localhost:9092 --topic air-quality-e2e-clean
```

New empty topics should report offset 0 in all four partitions.
The `--if-not-exists` option does not clear an existing topic.
Use new names if an independent test requires empty topics.

Topic names are configurable using `AIR_QUALITY_INPUT_TOPIC` and
`AIR_QUALITY_CLEAN_TOPIC`. Configure them consistently in the sbt Shell
as described in the [Streaming Setup Guide](streaming-setup.md).
The checkpoint paths do not change automatically with topic names.

## 6. Run the Producer

From the configured sbt Shell in the project root:

```scala
runMain producer.KafkaProducerApp
```

Confirm the printed topic matches the intended input topic. The producer
sends 20,000 readings, including intentional duplicates, and writes the
same generated dataset to `data/air_quality_readings.jsonl`.

## 7. Test the Consumer

```bash
cd /c/kafka
./bin/windows/kafka-console-consumer.bat --bootstrap-server localhost:9092 --topic air-quality-readings --from-beginning --max-messages 5
```

Check partition offsets for the default topics:

```bash
./bin/windows/kafka-get-offsets.bat --bootstrap-server localhost:9092 --topic air-quality-readings
./bin/windows/kafka-get-offsets.bat --bootstrap-server localhost:9092 --topic air-quality-clean
```

Substitute the configured topic names when testing isolated topics.
For a single fresh producer run followed by successful deduplication,
expect 20,000 input messages and 18,000 clean messages. Offset sums
represent message counts in this fresh test where start offsets are zero.

## 8. Observed Partition Distribution

The original producer test on a fresh input topic recorded:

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
- New Spark streaming queries use startingOffsets=earliest. Existing checkpoints determine offsets when resuming queries.
- Each producer run generates new data and appends messages to the input topic. It also replaces the locally generated data file.
- The generated dataset is saved locally for exact comparisons.
- Timestamps represent simulated event times.
- Duplicate readings are intentionally preserved in the raw topic and removed by Spark and the hybrid Bloom Filter before writing to the clean topic.
- MongoDB storage consumes the clean topic. Keep topics, streaming checkpoints, storage checkpoints and the database consistent across restarts.
- A fresh checkpoint with an old input topic can replay messages. Use an isolated test setup for a full replay, as described in the Streaming Setup Guide.

## Stop Kafka

Stop the producer and streaming applications first, then press Ctrl+C
in the Kafka server terminal.

Do not delete or reformat C:\kafka\data.
