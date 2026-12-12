# Spark Structured Streaming

## 1. Overview

This module reads air quality data from Kafka, validates the readings, removes duplicates, calculates statistics by location and generates pollution alerts.

```text
Kafka (air-quality-readings)
    -> Parsing, validation and deduplication
    -> Kafka (air-quality-clean)
    -> Window statistics and pollution alerts
```

| File | Purpose |
|---|---|
| `ReadingProcessor.scala` | Kafka input, JSON parsing, validation and deduplication |
| `AirQualityAnalytics.scala` | Window statistics and alerts |
| `StreamingApp.scala` | Streaming queries and checkpoints |
| `StreamingCheck.scala` | Functional tests and data verification |

## 2. Configuration

Tested on Windows 11 using IntelliJ IDEA, Java 17, Scala 2.12.18, sbt 1.10.7, Spark 3.5.8 and Kafka 3.9.2.

| Setting | Value |
|---|---|
| Kafka server | localhost:9092 |
| Input topic | air-quality-readings |
| Output topic | air-quality-clean |
| Tumbling window | 5 minutes |
| Event-time watermark | 10 minutes |
| Live processing trigger | 5 seconds |
| Alert thresholds | PM2.5 >= 75 or PM10 >= 150 |

Readings with missing or invalid fields are rejected. Timestamps are processed in UTC. Duplicate IDs are currently removed using Spark's `dropDuplicatesWithinWatermark`. The alert thresholds are project-specific test values, not official health standards.

## 3. Running the Application

Start Kafka and prepare the input topic using the [Kafka Setup Guide](kafka-setup.md). Create the clean topic from PowerShell with Java 17 active:

```powershell
cd C:\kafka
.\bin\windows\kafka-topics.bat --create --if-not-exists --topic air-quality-clean --bootstrap-server localhost:9092 --partitions 4 --replication-factor 1
```

For the initial test, use an empty clean topic and fresh checkpoints with one producer run. Keep Kafka running.

In the IntelliJ sbt Shell, use Java 17 and execute each command separately:

```scala
set Compile / run / fork := true
set Compile / run / javaOptions ++= Seq("-Xmx2g", "-Djdk.reflect.useDirectMethodHandle=false", "--add-opens=java.security.jgss/sun.security.krb5=ALL-UNNAMED") ++ Seq("java.lang", "java.lang.invoke", "java.lang.reflect", "java.io", "java.net", "java.nio", "java.util", "java.util.concurrent", "java.util.concurrent.atomic", "jdk.internal.ref", "sun.nio.ch", "sun.nio.cs", "sun.security.action", "sun.util.calendar").map(p => "--add-opens=java.base/" + p + "=ALL-UNNAMED")
compile
runMain streaming.StreamingApp once
runMain streaming.StreamingApp verify
```

Reapply the two `set` commands after restarting sbt. Use `runMain streaming.StreamingApp live` for continuous processing. Stop the application manually to exit.

## 4. Test Results

Tests were performed on December 11, 2026 with the producer's 20,000 readings. All verification checks passed after the verification comparison was corrected.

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

Example window from the streaming output (Nablus, 11:00-11:05 UTC): 81 readings, average PM2.5 of 42.95 and average PM10 of 84.03.

### Restart and Live Tests

- Restart: all three queries processed zero new rows; the clean topic remained at 18,000 messages.
- Live: three messages were sent (one normal reading and two copies of a high-pollution reading). Two unique readings were processed and one alert was displayed.
- Final clean topic offsets: 3602, 7200, 0, 7200 (18,002 messages in this test).

Check the offsets using:

```powershell
.\bin\windows\kafka-get-offsets.bat --bootstrap-server localhost:9092 --topic air-quality-clean
```

## 5. Integration Notes

- Bloom Filter: the integration point is `ReadingProcessor.removeDuplicates`. Alternatively, a separate Bloom-based writer can publish to `air-quality-clean` while `analytics-once` or `analytics-live` runs the downstream queries. Do not run both cleaning writers together. Bloom positives need exact verification if valid readings must not be lost.
- MongoDB: use the clean topic for readings and `AirQualityAnalytics.windowStatistics` and `pollutionAlerts` for the other outputs. Use `reading_id`, `alert_id`, and `(location, window_start, window_end)` as stable keys for their respective collections.
- Checkpoints are stored outside the repository under `~/.airquality-bigdata/streaming-v1/`. Keep them consistent with the Kafka topics. Kafka writes are at-least-once; use idempotent storage writes.
- The watermark can discard older events, including overlapping simulated timestamps from repeated producer runs. Use a fresh, isolated test setup for a full replay.

Bloom Filter integration, MongoDB storage and abrupt-failure recovery have not yet been tested. Statistics and alerts currently use console output.

## References

- https://spark.apache.org/docs/3.5.8/structured-streaming-programming-guide.html
- https://spark.apache.org/docs/3.5.8/structured-streaming-kafka-integration.html
