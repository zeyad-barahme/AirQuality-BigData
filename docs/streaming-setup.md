# Spark Structured Streaming

## 1. Overview

This module reads air quality data from Kafka, validates the readings,
removes duplicate IDs using the hybrid Bloom Filter, calculates statistics
by location and generates pollution alerts.

```text
Kafka (air-quality-readings)
    -> Parsing and validation
    -> Hybrid Bloom Filter with exact ID verification
    -> Kafka (air-quality-clean)
    -> Console analytics and MongoDB streaming storage
    -> Spark SQL and HTML dashboard (from MongoDB)
```

| File | Purpose |
|---|---|
| `ReadingProcessor.scala` | Kafka input, JSON parsing, validation and deduplication |
| `AirQualityAnalytics.scala` | Window statistics and alerts |
| `StreamingApp.scala` | Streaming queries and checkpoints |
| `StreamingCheck.scala` | Functional tests and data verification |
| `BloomStreamingDeduplicator.scala` | Checkpointed hybrid duplicate detection |
| `MongoDBStreamingApp.scala` | Reads the clean topic and stores readings, alerts and window statistics |
| `MongoDBStorage.scala` | MongoDB upserts using stable document IDs |
| `BatchAnalytics.scala` | Six Spark SQL queries over MongoDB data |
| `DashboardApp.scala` | HTML dashboard generation |

## 2. Configuration

Tested on Windows 11 using IntelliJ IDEA, Java 17, Scala 2.12.18,
sbt 1.10.7, Spark 3.5.8 and Kafka 3.9.2.

| Setting | Value |
|---|---|
| Kafka server | localhost:9092 |
| Input topic (default) | air-quality-readings |
| Clean topic (default) | air-quality-clean |
| Tumbling window | 5 minutes |
| Event-time watermark | 10 minutes |
| Live processing trigger | 5 seconds |
| Alert thresholds | PM2.5 >= 75 or PM10 >= 150 |
| MongoDB URI | mongodb://localhost:27017 |
| MongoDB database | air_quality |

Readings with missing or invalid fields are rejected. Timestamps are
processed in UTC. `ReadingProcessor.removeDuplicates` uses the hybrid
Bloom Filter in streaming mode and exact ID deduplication in batch mode.
The streaming detector partitions IDs into 16 state buckets and verifies
Bloom positives against an exact set. Its state is checkpointed without
a timeout. The watermark applies to window aggregation, not to eviction
of duplicate IDs. The alert thresholds are project-specific test values,
not official health standards.

## 3. Running the Application

### Prepare the services and test data

Start Kafka and create both topics using the [Kafka Setup Guide](kafka-setup.md).
Start MongoDB and check that localhost ports 9092 and 27017 are available.
Use Java 17 for Kafka and sbt. On Windows, configure the local Hadoop
helper (`winutils.exe` and `HADOOP_HOME`) if required by Spark.

For a fresh end-to-end run, use empty input and clean topics, fresh
checkpoints for both streaming applications, and an empty `air_quality`
database (or empty target collections). Check the database in MongoDB
Compass before running storage. Do not delete existing databases,
Kafka topics or checkpoint files just to start another test.

### Configure the sbt Shell

In the IntelliJ sbt Shell, use Java 17 and execute each command separately:

```scala
set Compile / run / fork := true
set Compile / run / javaOptions ++= Seq("-Xmx2g", "-Djdk.reflect.useDirectMethodHandle=false", "--add-opens=java.security.jgss/sun.security.krb5=ALL-UNNAMED") ++ Seq("java.lang", "java.lang.invoke", "java.lang.reflect", "java.io", "java.net", "java.nio", "java.util", "java.util.concurrent", "java.util.concurrent.atomic", "jdk.internal.ref", "sun.nio.ch", "sun.nio.cs", "sun.security.action", "sun.util.calendar").map(p => "--add-opens=java.base/" + p + "=ALL-UNNAMED")
```

For the isolated end-to-end topics used in the December 12 test, create
`air-quality-e2e-input` and `air-quality-e2e-clean` as described in the
Kafka Setup Guide, then execute:

```scala
set Compile / run / envVars ++= Map("AIR_QUALITY_INPUT_TOPIC" -> "air-quality-e2e-input", "AIR_QUALITY_CLEAN_TOPIC" -> "air-quality-e2e-clean")
show Compile / run / envVars
```

For the default topics, use their names instead. Keep the same topic
configuration for the producer, cleaning, verification and storage.
These sbt settings are temporary; reapply them after restarting sbt.

### Component tests and end-to-end run

```scala
compile
runMain storage.MongoDBTest
runMain bloom.HybridDuplicateDetectorTest
runMain storage.MongoDBStorageTest
```

`MongoDBStorageTest` creates a separate database with an
`air_quality_test_` prefix and a random suffix. It does not use the
main project's collections.

Once the test environment is ready, run each command in order:

```scala
runMain producer.KafkaProducerApp
runMain streaming.StreamingApp once
runMain streaming.StreamingApp verify
runMain storage.MongoDBStreamingApp once
runMain analytics.BatchAnalytics
runMain dashboard.DashboardApp
```

`once` uses AvailableNow triggers to process available data and exit.
`verify` compares the raw input against the clean topic and computes
batch verification statistics. It does not write new Kafka messages
or verify all MongoDB documents.

Open the generated dashboard using PowerShell:

```powershell
Invoke-Item "$env:USERPROFILE\.airquality-bigdata\dashboard\air-quality-dashboard.html"
```

### Continuous processing

`runMain streaming.StreamingApp live` runs cleaning and console
analytics continuously. `runMain storage.MongoDBStreamingApp live`
reads the clean topic and writes to MongoDB continuously. To run them
together, use separate configured sbt sessions with matching topics.
Stop the streaming applications before stopping Kafka or MongoDB.
The dashboard must be regenerated to reflect new stored data.

`analytics-once` and `analytics-live` are alternative console-only
modes that read the clean topic without starting the cleaning writer.
Do not start multiple cleaning writers for the same pipeline, or
multiple instances sharing a checkpoint.

## 4. Test Results

### Baseline Streaming Test (December 11, 2026)

These results were recorded before the hybrid Bloom Filter integration,
using Spark's previous deduplication implementation and the producer's
20,000 readings. All verification checks passed after the verification
comparison was corrected.

| Metric | Result |
|---|---:|
| Input readings | 20,000 |
| Invalid input readings | 0 |
| Duplicates removed | 2,000 |
| Unique clean readings | 18,000 |
| Missing readings | 0 |
| Unexpected or repeated output readings | 0 |
| Pollution alerts (batch verification) | 1,828 |
| Location/window groups (batch verification) | 272 |
| Initial run time (sbt) | 21 seconds |
| Verification time (sbt) | 14 seconds |

Example window from the streaming output (Nablus, 11:00-11:05 UTC):
81 readings, average PM2.5 of 42.95 and average PM10 of 84.03.

- Restart: all three queries processed zero new rows; the clean topic remained at 18,000 messages.
- Live: three messages were sent (one normal reading and two copies of a high-pollution reading). Two unique readings were processed and one alert was displayed.
- Final clean topic offsets: 3602, 7200, 0, 7200 (18,002 messages in this test).

### Integrated Test (December 12, 2026)

All four project contributions were merged into `main` (commit
`dc88d8e`). The test used fresh topics `air-quality-e2e-input` and
`air-quality-e2e-clean`, each with four partitions, fresh streaming and
storage checkpoints, and a new project database.

All 22 Scala files compiled successfully. The MongoDB connection,
hybrid duplicate detector, false-positive verification, and MongoDB
storage tests passed. The storage test also verified upserts and
updated window averages using two sample readings.

| Metric | Result |
|---|---:|
| Input readings | 20,000 |
| Valid input readings | 20,000 |
| Invalid input readings | 0 |
| Duplicates removed | 2,000 |
| Clean topic messages | 18,000 |
| Unique clean IDs | 18,000 |
| Missing expected readings | 0 |
| Unexpected or repeated readings | 0 |
| Pollution alerts (batch verification) | 1,789 |
| Location/window groups (batch verification) | 272 |
| MongoDB readings | 18,000 |
| MongoDB alerts (SQL totals) | 1,789 |
| MongoDB window statistics (Compass count) | 272 |
| Sensors / locations | 10 / 4 |
| Average PM2.5 / PM10 | 38.27 / 78.35 |
| Alert rate | 9.94% |

| Execution (sbt) | Time |
|---|---:|
| Compile | 8 seconds |
| MongoDB storage component test | 14 seconds |
| Kafka Producer | 226 seconds |
| Streaming and hybrid deduplication | 18 seconds |
| Streaming verification | 20 seconds |
| MongoDB streaming storage | 19 seconds |
| Spark SQL analytics | 17 seconds |
| Dashboard generation | 16 seconds |

The six SQL queries completed successfully. Location totals were:

| Location | Readings | Alerts | Alert rate |
|---|---:|---:|---:|
| Nablus | 5,400 | 564 | 10.44% |
| Tulkarm | 3,600 | 354 | 9.83% |
| Jenin | 5,400 | 524 | 9.70% |
| Ramallah | 3,600 | 347 | 9.64% |

The generated dashboard was opened in a browser and its summary,
location charts, alert rate, alerts table and latest window statistics
were checked against the results. The dataset is randomly generated,
so alert counts and averages can differ across independent runs.

### Integrated Restart Test

Without sending new messages, the following commands were run again:

```scala
runMain streaming.StreamingApp once
runMain storage.MongoDBStreamingApp once
runMain streaming.StreamingApp verify
```

The streaming restart took 5 seconds and all three queries reported zero
new input rows. The storage restart completed in 4 seconds without a new
write-batch message. Verification took 15 seconds and again reported
20,000 input readings, 18,000 unique clean readings, 1,789 alerts,
272 window groups, zero missing readings and zero unexpected or repeated
readings. This confirms normal checkpoint resumption with no new input;
it does not establish abrupt-failure recovery.

For the separate hybrid filter evaluation and integrated state recovery
test, see [Bloom Filter Results](bloom-filter-results.md).

## 5. Integration Notes and Limitations

- Checkpoint roots are fixed outside the repository: `~/.airquality-bigdata/streaming-bloom-v1/` (`clean`, `statistics`, `alerts`) and `~/.airquality-bigdata/mongo-storage-v1/` (`readings_alerts`, `statistics`). The previous baseline used `streaming-v1` instead.
- Resume with the same topics, database and checkpoint directories. Changing topics does not change these paths. Starting with a fresh checkpoint and an existing input topic can replay old messages; writing into an existing clean topic can create duplicates.
- For a separate full replay, stop all streaming queries, preserve or back up the existing checkpoint directories and database, and use new empty Kafka topics and fresh checkpoints. Since the database name is fixed, use a separate local MongoDB environment or arrange an explicit safe reset/backup of the project collections before an independent run. Do not erase unrelated databases. Do not reuse the saved checkpoints with the new topics. Preserve the original topic/checkpoint/database combination if resuming it later.
- Kafka sink writes are at-least-once. MongoDB uses `reading_id`, `alert_id`, and location/window-based IDs for upserts. This prevents duplicate documents for the same keys, but does not guarantee exactly-once aggregate calculations after arbitrary failures.
- The hybrid detector retains an exact set of all seen IDs with no eviction. Its state can grow over time; standalone Bloom Filter memory measurements do not represent the memory use of the hybrid implementation.
- The 10-minute watermark can discard late events from window statistics. Repeated producer runs can generate overlapping event times. A fresh isolated run is recommended for reproducible full-dataset comparisons.
- The integrated once-mode run and normal restart passed. Abrupt-failure recovery, long-running memory behavior, and a simultaneous full-pipeline live run were not evaluated in this test. The dashboard is a generated batch snapshot, not a live web service.
