
package dashboard

import common.ProjectConfig
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.functions._

import com.sun.net.httpserver.{HttpExchange, HttpHandler, HttpServer}

import java.net.{InetSocketAddress, URLDecoder}
import java.nio.charset.StandardCharsets
import java.time.Instant
import java.util.Locale
import java.util.concurrent.{CountDownLatch, Executors, TimeUnit}
import java.util.concurrent.atomic.AtomicReference

import org.apache.spark.sql.expressions.Window

import scala.util.Try

object DashboardApp {

  private val DefaultPort = 8080

  // ---------------------------------------------
  // MongoDB
  // ---------------------------------------------

  private def readCollection(
                              spark: SparkSession,
                              database: String,
                              collection: String
                            ): DataFrame = {

    spark.read
      .format("mongodb")
      .option("connection.uri", ProjectConfig.MongoUri)
      .option("database", database)
      .option("collection", collection)
      .option(
        "partitioner",
        "com.mongodb.spark.sql.connector.read.partitioner.SinglePartitionPartitioner"
      )
      .load()
  }

  // ---------------------------------------------
  // Safe data conversion
  // ---------------------------------------------

  private def valueAsString(row: Row, index: Int): String = {

    if (row.isNullAt(index)) {
      ""
    } else {
      row.get(index) match {
        case timestamp: java.sql.Timestamp =>
          timestamp.toInstant.toString

        case date: java.util.Date =>
          Instant.ofEpochMilli(date.getTime).toString

        case value =>
          value.toString
      }
    }
  }

  private def valueAsDouble(row: Row, index: Int): Double = {

    if (row.isNullAt(index)) {
      0.0
    } else {
      row.get(index) match {
        case number: java.lang.Number =>
          number.doubleValue()

        case decimal: org.apache.spark.sql.types.Decimal =>
          decimal.toDouble

        case value =>
          Try(value.toString.toDouble).getOrElse(0.0)
      }
    }
  }

  private def valueAsLong(row: Row, index: Int): Long = {

    if (row.isNullAt(index)) {
      0L
    } else {
      row.get(index) match {
        case number: java.lang.Number =>
          number.longValue()

        case decimal: org.apache.spark.sql.types.Decimal =>
          decimal.toLong

        case value =>
          Try(value.toString.toLong).getOrElse(0L)
      }
    }
  }

  private def jsonString(value: String): String = {

    val builder = new StringBuilder

    Option(value).getOrElse("").foreach {

      case '"'  => builder.append("\\\"")
      case '\\' => builder.append("\\\\")
      case '\b' => builder.append("\\b")
      case '\f' => builder.append("\\f")
      case '\n' => builder.append("\\n")
      case '\r' => builder.append("\\r")
      case '\t' => builder.append("\\t")

      case c if c < ' ' =>
        builder.append(
          String.format(
            Locale.US,
            "\\u%04x",
            Int.box(c.toInt)
          )
        )

      case c =>
        builder.append(c)
    }

    "\"" + builder.toString() + "\""
  }

  private def jsonNumber(value: Double): String = {

    if (!java.lang.Double.isFinite(value)) {
      "0.0"
    } else {
      String.format(
        Locale.US,
        "%.2f",
        Double.box(value)
      )
    }
  }

  // Keep three decimal places for alert percentages so small live changes
  // remain visible in the dashboard without changing other metric formats.
  private def jsonPercentage(value: Double): String = {

    if (!java.lang.Double.isFinite(value)) {
      "0.000"
    } else {
      String.format(
        Locale.US,
        "%.3f",
        Double.box(value)
      )
    }
  }

  // ---------------------------------------------
  // Build cached dashboard snapshots from MongoDB
  // ---------------------------------------------

  private def dashboardData(
                             spark: SparkSession,
                             database: String
                           ): Map[String, String] = {

    val session = spark.newSession()

    val readings = readCollection(
      session,
      database,
      ProjectConfig.ReadingsCollection
    ).cache()

    val alerts = readCollection(
      session,
      database,
      ProjectConfig.AlertsCollection
    ).cache()

    val statistics = readCollection(
      session,
      database,
      ProjectConfig.StatisticsCollection
    ).cache()

    try {

      readings.createOrReplaceTempView("readings")
      alerts.createOrReplaceTempView("alerts")
      statistics.createOrReplaceTempView("window_statistics")

      // General indicators

      val overview = session.sql("""
        SELECT
          COUNT(*) AS total_readings,
          COUNT(DISTINCT sensor_id) AS total_sensors,
          COUNT(DISTINCT location) AS total_locations,
          COALESCE(AVG(pm25), 0.0) AS avg_pm25,
          COALESCE(AVG(pm10), 0.0) AS avg_pm10
        FROM readings
      """).first()

      val totalReadings = valueAsLong(overview, 0)
      val totalSensors = valueAsLong(overview, 1)
      val totalLocations = valueAsLong(overview, 2)

      val averagePM25 = valueAsDouble(overview, 3)
      val averagePM10 = valueAsDouble(overview, 4)

      // Pollution alerts

      val totalAlerts = session.sql("""
        SELECT COUNT(DISTINCT r.reading_id)
        FROM readings r
        INNER JOIN alerts a
          ON r.reading_id = a.reading_id
      """).first().getLong(0)

      val alertPercentage =
        if (totalReadings > 0) {
          totalAlerts * 100.0 / totalReadings
        } else {
          0.0
        }

      // Locations

      val locationRows = session.sql("""
        SELECT
          location,
          COUNT(*) AS reading_count,
          ROUND(AVG(pm25), 2) AS avg_pm25,
          ROUND(AVG(pm10), 2) AS avg_pm10
        FROM readings
        GROUP BY location
        ORDER BY avg_pm25 DESC
      """).collect()

      val availableLocations =
        locationRows.map(row => valueAsString(row, 0)).toSeq

      val locationJson = availableLocations
        .map(jsonString)
        .mkString("[", ",", "]")

      val locationStatsJson = locationRows.map { row =>

        s"""{
          "location": ${jsonString(valueAsString(row, 0))},
          "readingCount": ${valueAsLong(row, 1)},
          "avgPM25": ${jsonNumber(valueAsDouble(row, 2))},
          "avgPM10": ${jsonNumber(valueAsDouble(row, 3))}
        }"""

      }.mkString("[", ",", "]")

      // Prepare one shared trend DataFrame.
      // The "All" chart and each city chart are computed in this refresh,
      // not when a browser requests /api/data.

      val trendBase = readings
        .select(
          col("timestamp").cast("string").as("event_time"),
          col("timestamp").as("sort_time"),
          col("pm25").cast("double").as("pm25"),
          col("pm10").cast("double").as("pm10"),
          col("sensor_id").cast("string").as("sensor_id"),
          col("location").cast("string").as("location")
        )

      val allTrendRows = trendBase
        .orderBy(col("sort_time").desc)
        .limit(40)
        .collect()
        .reverse
        .toSeq

      // Keep the latest 40 readings for every location in a single
      // Spark window operation.
      val locationTrendRows: Map[String, Seq[Row]] =
        trendBase
          .withColumn(
            "_row_number",
            row_number().over(
              Window
                .partitionBy(col("location"))
                .orderBy(col("sort_time").desc)
            )
          )
          .filter(col("_row_number") <= 40)
          .drop("_row_number")
          .collect()
          .groupBy(row => valueAsString(row, 5))
          .map {
            case (location, rows) =>
              location -> rows
                .sortBy(row => valueAsString(row, 0))
                .toSeq
          }

      // Alert types

      val alertRows = session.sql("""
        SELECT
          location,
          alert_type,
          COUNT(*) AS alert_count
        FROM alerts
        GROUP BY location, alert_type
        ORDER BY alert_count DESC
      """).collect()

      val alertJson = alertRows.map { row =>

        s"""{
          "location": ${jsonString(valueAsString(row, 0))},
          "alertType": ${jsonString(valueAsString(row, 1))},
          "count": ${valueAsLong(row, 2)}
        }"""

      }.mkString("[", ",", "]")

      // Latest window statistics

      val windowRows = session.sql("""
        SELECT
          location,
          CAST(window_start AS STRING) AS window_start,
          CAST(window_end AS STRING) AS window_end,
          reading_count,
          avg_pm25,
          avg_pm10
        FROM window_statistics
        ORDER BY window_start DESC, location
        LIMIT 20
      """).collect()

      val windowJson = windowRows.map { row =>

        s"""{
          "location": ${jsonString(valueAsString(row, 0))},
          "start": ${jsonString(valueAsString(row, 1))},
          "end": ${jsonString(valueAsString(row, 2))},
          "count": ${valueAsLong(row, 3)},
          "avgPM25": ${jsonNumber(valueAsDouble(row, 4))},
          "avgPM10": ${jsonNumber(valueAsDouble(row, 5))}
        }"""

      }.mkString("[", ",", "]")

      // Create the same API response shape for "All" and each city.
      // HTTP requests will only read these prepared strings from memory.

      val generatedAt = Instant.now().toString

      def buildSnapshot(
                         selectedLocation: String,
                         trendRows: Seq[Row]
                       ): String = {

        val trendJson = trendRows.map { row =>

          s"""{
            "time": ${jsonString(valueAsString(row, 0))},
            "pm25": ${jsonNumber(valueAsDouble(row, 2))},
            "pm10": ${jsonNumber(valueAsDouble(row, 3))},
            "sensorId": ${jsonString(valueAsString(row, 4))},
            "location": ${jsonString(valueAsString(row, 5))}
          }"""

        }.mkString("[", ",", "]")

        val latestReadingTime =
          trendRows.lastOption
            .map(row => valueAsString(row, 0))
            .getOrElse("No readings yet")

        s"""{
          "generatedAt": ${jsonString(generatedAt)},
          "totalReadings": $totalReadings,
          "totalSensors": $totalSensors,
          "totalLocations": $totalLocations,
          "avgPM25": ${jsonNumber(averagePM25)},
          "avgPM10": ${jsonNumber(averagePM10)},
          "totalAlerts": $totalAlerts,
          "alertPercentage": ${jsonPercentage(alertPercentage)},
          "selectedLocation": ${jsonString(selectedLocation)},
          "latestReadingTime": ${jsonString(latestReadingTime)},
          "locations": $locationJson,
          "locationStats": $locationStatsJson,
          "trend": $trendJson,
          "alerts": $alertJson,
          "windows": $windowJson
        }"""
      }

      val allTrendSnapshots =
        Map("All" -> allTrendRows) ++ locationTrendRows

      allTrendSnapshots.map {
        case (location, trendRows) =>
          location -> buildSnapshot(location, trendRows)
      }

    } finally {

      readings.unpersist()
      alerts.unpersist()
      statistics.unpersist()
    }
  }

  // ---------------------------------------------
  // Dashboard HTML
  // ---------------------------------------------

  private val htmlPage = """
<!DOCTYPE html>
<html lang="en">

<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">

<title>Air Quality Monitoring Dashboard</title>

<style>

* {
  box-sizing: border-box;
}

body {
  margin: 0;
  font-family: Arial, sans-serif;
  background: #f1f5f9;
  color: #1e293b;
}

header {
  background: #10263b;
  color: white;
  padding: 28px;
}

header h1 {
  margin-top: 0;
}

.status {
  display: inline-block;
  background: #166534;
  color: white;
  padding: 7px 13px;
  border-radius: 20px;
  font-size: 13px;
}

.status.error {
  background: #b91c1c;
}

main {
  max-width: 1250px;
  margin: auto;
  padding: 25px;
}

.cards {
  display: grid;
  grid-template-columns:
    repeat(auto-fit, minmax(175px, 1fr));
  gap: 15px;
}

.card, section {
  background: white;
  padding: 21px;
  border-radius: 12px;
  box-shadow: 0 3px 12px #0000000d;
}

.card strong {
  display: block;
  font-size: 29px;
  color: #0891b2;
  margin-top: 12px;
}

section {
  margin-top: 24px;
  overflow-x: auto;
}

.section-heading {
  display: flex;
  justify-content: space-between;
  align-items: center;
  flex-wrap: wrap;
  gap: 12px;
}

select {
  padding: 10px;
  border: 1px solid #cbd5e1;
  border-radius: 7px;
  background: white;
  font-size: 14px;
}

.chart-container {
  position: relative;
  width: 100%;
  overflow-x: auto;
}

svg {
  width: 100%;
  min-width: 500px;
  height: auto;
}

.chart-point {
  cursor: crosshair;
  outline: none;
}

.chart-point:focus {
  stroke: #0f172a;
  stroke-width: 3;
}

.chart-tooltip {
  display: none;
  position: fixed;
  z-index: 10000;
  max-width: 290px;
  padding: 11px 13px;
  border: 1px solid #cbd5e1;
  border-radius: 9px;
  background: #0f172a;
  color: #f8fafc;
  box-shadow: 0 8px 24px #00000030;
  pointer-events: none;
  font-size: 13px;
  line-height: 1.55;
}

.chart-tooltip .tooltip-heading {
  margin-bottom: 5px;
  color: #67e8f9;
  font-weight: bold;
}

.chart-tooltip strong {
  color: #ffffff;
}

.legend {
  display: flex;
  gap: 22px;
  margin-top: 12px;
  flex-wrap: wrap;
}

.legend span {
  font-weight: bold;
}

.pm25-color {
  color: #0891b2;
}

.pm10-color {
  color: #6366f1;
}

table {
  width: 100%;
  border-collapse: collapse;
  min-width: 550px;
}

th, td {
  padding: 12px;
  border-bottom: 1px solid #e2e8f0;
  text-align: left;
}

th {
  background: #10263b;
  color: white;
}

.alert {
  color: #dc2626;
}

.small-info {
  color: #64748b;
  font-size: 13px;
}

footer {
  text-align: center;
  color: #64748b;
  padding: 25px;
}

</style>
</head>

<body>

<header>

  <h1>Air Quality Monitoring Dashboard</h1>

  <p>Big Data Engineering - An-Najah National University</p>

  <span id="connectionStatus" class="status">
    CONNECTING...
  </span>

  <p class="small-info" style="color:#cbd5e1">
    Simulated sensor data | Live monitoring
  </p>

</header>

<main>

  <p>
    Database: <strong id="databaseName">Air Quality</strong>
  </p>

  <p class="small-info">
    Last dashboard update:
    <span id="lastUpdate">Waiting...</span>
  </p>

  <p class="small-info">
    Latest reading:
    <span id="latestReading">Waiting...</span>
  </p>

  <div class="cards">

    <div class="card">
      Total Readings
      <strong id="totalReadings">0</strong>
    </div>

    <div class="card">
      Active Sensors
      <strong id="totalSensors">0</strong>
    </div>

    <div class="card">
      Locations
      <strong id="totalLocations">0</strong>
    </div>

    <div class="card">
      Average PM2.5
      <strong id="avgPM25">0</strong>
    </div>

    <div class="card">
      Average PM10
      <strong id="avgPM10">0</strong>
    </div>

    <div class="card">
      Pollution Alerts
      <strong id="totalAlerts">0</strong>
    </div>

    <div class="card">
      Alert Percentage
      <strong id="alertPercentage">0%</strong>
    </div>

  </div>

  <section>

    <div class="section-heading">

      <h2>Live Pollution Curves</h2>

      <select id="locationSelect">
        <option value="All">All Locations</option>
      </select>

    </div>

    <p class="small-info">
      Latest 40 readings. The browser checks every 5 seconds; data refreshes in the background.
    </p>

    <div class="chart-container" id="chartContainer">

      <svg id="trendChart"
           viewBox="0 0 900 320"
           role="img"
           aria-label="Live PM2.5 and PM10 readings chart">

        <text x="300" y="150">
          Waiting for readings...
        </text>

      </svg>

    </div>

    <div id="chartTooltip"
         class="chart-tooltip"
         role="status"
         aria-live="polite"></div>

    <div class="legend">
      <span class="pm25-color">● PM2.5</span>
      <span class="pm10-color">● PM10</span>
    </div>

  </section>

  <section>

    <h2>Pollution by Location</h2>

    <table>
      <thead>
        <tr>
          <th>Location</th>
          <th>Readings</th>
          <th>Average PM2.5</th>
          <th>Average PM10</th>
        </tr>
      </thead>

      <tbody id="locationTable"></tbody>
    </table>

  </section>

  <section>

    <h2>Pollution Alert Rate</h2>

    <h1 class="alert" id="alertRate">0%</h1>

    <p id="alertExplanation">
      Waiting for data...
    </p>

  </section>

  <section>

    <h2>Pollution Alerts by Location</h2>

    <table>
      <thead>
        <tr>
          <th>Location</th>
          <th>Alert Type</th>
          <th>Count</th>
        </tr>
      </thead>

      <tbody id="alertTable"></tbody>
    </table>

  </section>

  <section>

    <h2>Latest Window Statistics (UTC)</h2>

    <table>
      <thead>
        <tr>
          <th>Location</th>
          <th>Window Start</th>
          <th>Window End</th>
          <th>Readings</th>
          <th>Average PM2.5</th>
          <th>Average PM10</th>
        </tr>
      </thead>

      <tbody id="windowTable"></tbody>
    </table>

  </section>

</main>

<footer>

  Real-Time Air Quality Monitoring and Analysis

  <br><br>

  Apache Spark | MongoDB | Apache Kafka | Scala

</footer>

<script>

const $ = id => document.getElementById(id);

let selectedLocation = "All";
let refreshing = false;

function formatNumber(value) {
  return Number(value || 0).toLocaleString(
    "en-US",
    { maximumFractionDigits: 2 }
  );
}

function formatPercentage(value) {
  return Number(value || 0).toLocaleString(
    "en-US",
    {
      minimumFractionDigits: 3,
      maximumFractionDigits: 3
    }
  );
}

function escapeHtml(value) {
  return String(value ?? "").replace(
    /[&<>"']/g,
    character => ({
      "&": "&amp;",
      "<": "&lt;",
      ">": "&gt;",
      '"': "&quot;",
      "'": "&#39;"
    })[character]
  );
}

// ----------------------------------
// Location selector
// ----------------------------------

function updateLocations(locations) {

  const select = $("locationSelect");

  const options = ["All", ...locations];

  if (!options.includes(selectedLocation)) {
    selectedLocation = "All";
  }

  select.innerHTML = options.map(location => {

    const label =
      location === "All" ? "All Locations" : location;

    return `<option value="${escapeHtml(location)}">
      ${escapeHtml(label)}
    </option>`;

  }).join("");

  select.value = selectedLocation;
}

// ----------------------------------
// Draw live SVG chart
// ----------------------------------

function drawChart(points) {

  const svg = $("trendChart");
  hideChartTooltip();

  if (!points || points.length === 0) {

    svg.innerHTML = `
      <text x="300" y="150" fill="#64748b">
        Waiting for readings...
      </text>
    `;

    return;
  }

  const width = 900;
  const height = 320;
  const padding = 55;

  const values = points.flatMap(point => [
    Number(point.pm25) || 0,
    Number(point.pm10) || 0
  ]);

  const maxValue = Math.max(10, ...values);

  const plotWidth = width - 2 * padding;
  const plotHeight = height - 2 * padding;

  function xPosition(index) {
    return padding +
      index * plotWidth /
      Math.max(1, points.length - 1);
  }

  function yPosition(value) {
    return height - padding -
      (value / maxValue) * plotHeight;
  }

  const pm25Points = points.map((point, index) =>
    `${xPosition(index)},${yPosition(Number(point.pm25) || 0)}`
  ).join(" ");

  const pm10Points = points.map((point, index) =>
    `${xPosition(index)},${yPosition(Number(point.pm10) || 0)}`
  ).join(" ");

  // Add a visible, keyboard-focusable marker for every reading.
  const pm25Markers = points.map((point, index) => {
    const value = Number(point.pm25) || 0;
    const label =
      `PM2.5 ${formatNumber(value)}, ${point.time || ""}, ` +
      `${point.location || ""}, ${point.sensorId || ""}`;

    return `
      <circle
        class="chart-point"
        data-index="${index}"
        data-series="PM2.5"
        cx="${xPosition(index)}"
        cy="${yPosition(value)}"
        r="5"
        fill="#0891b2"
        stroke="#ffffff"
        stroke-width="2"
        tabindex="0"
        role="button"
        aria-label="${escapeHtml(label)}">
        <title>${escapeHtml(label)}</title>
      </circle>
    `;
  }).join("");

  const pm10Markers = points.map((point, index) => {
    const value = Number(point.pm10) || 0;
    const label =
      `PM10 ${formatNumber(value)}, ${point.time || ""}, ` +
      `${point.location || ""}, ${point.sensorId || ""}`;

    return `
      <circle
        class="chart-point"
        data-index="${index}"
        data-series="PM10"
        cx="${xPosition(index)}"
        cy="${yPosition(value)}"
        r="5"
        fill="#6366f1"
        stroke="#ffffff"
        stroke-width="2"
        tabindex="0"
        role="button"
        aria-label="${escapeHtml(label)}">
        <title>${escapeHtml(label)}</title>
      </circle>
    `;
  }).join("");

  svg.innerHTML = `

    <line
      x1="${padding}"
      y1="${padding}"
      x2="${padding}"
      y2="${height-padding}"
      stroke="#94a3b8"
    />

    <line
      x1="${padding}"
      y1="${height-padding}"
      x2="${width-padding}"
      y2="${height-padding}"
      stroke="#94a3b8"
    />

    <text x="8" y="${padding}"
          fill="#64748b" font-size="12">
      ${formatNumber(maxValue)}
    </text>

    <text x="25" y="${height-padding}"
          fill="#64748b" font-size="12">
      0
    </text>

    <polyline
      points="${pm25Points}"
      fill="none"
      stroke="#0891b2"
      stroke-width="3"
      stroke-linejoin="round"
      stroke-linecap="round"
    />

    <polyline
      points="${pm10Points}"
      fill="none"
      stroke="#6366f1"
      stroke-width="3"
      stroke-linejoin="round"
      stroke-linecap="round"
    />

    ${pm25Markers}
    ${pm10Markers}

  `;

  // Attach tooltip events after the SVG markers are created.
  svg.querySelectorAll(".chart-point").forEach(marker => {

    const show = event => {
      const index = Number(marker.getAttribute("data-index"));
      const point = points[index];

      if (!point) return;

      marker.setAttribute("r", "7");

      showChartTooltip(
        point,
        marker.getAttribute("data-series"),
        event,
        marker
      );
    };

    const hide = () => {
      marker.setAttribute("r", "5");
      hideChartTooltip();
    };

    marker.addEventListener("mouseenter", show);
    marker.addEventListener("mousemove", show);
    marker.addEventListener("mouseleave", hide);
    marker.addEventListener("focus", show);
    marker.addEventListener("blur", hide);
  });
}

// ----------------------------------
// Interactive chart tooltip
// ----------------------------------

function showChartTooltip(point, series, event, marker) {

  const tooltip = $("chartTooltip");
  if (!tooltip) return;

  const parsedTime = point.time ? new Date(point.time) : null;
  const displayTime =
    parsedTime && !Number.isNaN(parsedTime.getTime())
      ? parsedTime.toLocaleString()
      : String(point.time || "Unknown");

  tooltip.innerHTML = `
    <div class="tooltip-heading">
      ${escapeHtml(series)} reading
    </div>
    <div><strong>PM2.5:</strong>
      ${formatNumber(point.pm25)} µg/m³
    </div>
    <div><strong>PM10:</strong>
      ${formatNumber(point.pm10)} µg/m³
    </div>
    <div><strong>Location:</strong>
      ${escapeHtml(point.location || selectedLocation)}
    </div>
    <div><strong>Sensor:</strong>
      ${escapeHtml(point.sensorId || "Unknown")}
    </div>
    <div><strong>Time:</strong>
      ${escapeHtml(displayTime)}
    </div>
  `;

  tooltip.style.display = "block";

  let clientX;
  let clientY;

  if (
    event &&
    event.type !== "focus" &&
    typeof event.clientX === "number" &&
    typeof event.clientY === "number"
  ) {
    clientX = event.clientX;
    clientY = event.clientY;
  } else {
    const markerRect = marker.getBoundingClientRect();
    clientX = markerRect.left + markerRect.width / 2;
    clientY = markerRect.top + markerRect.height / 2;
  }

  const offset = 14;
  const tooltipRect = tooltip.getBoundingClientRect();

  let left = clientX + offset;
  let top = clientY + offset;

  if (left + tooltipRect.width > window.innerWidth - 8) {
    left = clientX - tooltipRect.width - offset;
  }

  if (top + tooltipRect.height > window.innerHeight - 8) {
    top = clientY - tooltipRect.height - offset;
  }

  tooltip.style.left = `${Math.max(8, left)}px`;
  tooltip.style.top = `${Math.max(8, top)}px`;
}

function hideChartTooltip() {
  const tooltip = $("chartTooltip");
  if (tooltip) {
    tooltip.style.display = "none";
  }
}

// ----------------------------------
// Update tables
// ----------------------------------

function updateTables(data) {

  $("locationTable").innerHTML =
    data.locationStats.map(row => `

      <tr>
        <td>${escapeHtml(row.location)}</td>
        <td>${formatNumber(row.readingCount)}</td>
        <td>${formatNumber(row.avgPM25)}</td>
        <td>${formatNumber(row.avgPM10)}</td>
      </tr>

    `).join("");

  $("alertTable").innerHTML =
    data.alerts.map(row => `

      <tr>
        <td>${escapeHtml(row.location)}</td>
        <td>${escapeHtml(row.alertType)}</td>
        <td>${formatNumber(row.count)}</td>
      </tr>

    `).join("");

  $("windowTable").innerHTML =
    data.windows.map(row => `

      <tr>
        <td>${escapeHtml(row.location)}</td>
        <td>${escapeHtml(row.start)}</td>
        <td>${escapeHtml(row.end)}</td>
        <td>${formatNumber(row.count)}</td>
        <td>${formatNumber(row.avgPM25)}</td>
        <td>${formatNumber(row.avgPM10)}</td>
      </tr>

    `).join("");
}

// ----------------------------------
// Refresh dashboard
// ----------------------------------

async function refreshDashboard() {

  if (refreshing) return;

  refreshing = true;

  try {

    const response = await fetch(
      "/api/data?location=" +
      encodeURIComponent(selectedLocation),
      { cache: "no-store" }
    );

    if (!response.ok) {
      throw new Error("Unable to retrieve dashboard data");
    }

    const data = await response.json();

    updateLocations(data.locations);

    $("totalReadings").textContent =
      formatNumber(data.totalReadings);

    $("totalSensors").textContent =
      formatNumber(data.totalSensors);

    $("totalLocations").textContent =
      formatNumber(data.totalLocations);

    $("avgPM25").textContent =
      formatNumber(data.avgPM25);

    $("avgPM10").textContent =
      formatNumber(data.avgPM10);

    $("totalAlerts").textContent =
      formatNumber(data.totalAlerts);

    $("alertPercentage").textContent =
      formatPercentage(data.alertPercentage) + "%";

    $("alertRate").textContent =
      formatPercentage(data.alertPercentage) + "%";

    $("alertExplanation").textContent =
      data.totalAlerts + " of " +
      data.totalReadings +
      " readings generated pollution alerts.";

    $("lastUpdate").textContent =
      new Date(data.generatedAt).toLocaleString();

    $("latestReading").textContent =
      data.latestReadingTime;

    drawChart(data.trend);

    updateTables(data);

    $("connectionStatus").textContent = "LIVE";

    $("connectionStatus").className = "status";

  } catch (error) {

    console.error(error);

    $("connectionStatus").textContent =
      "CONNECTION ERROR";

    $("connectionStatus").className =
      "status error";

  } finally {

    refreshing = false;
  }
}

// ----------------------------------
// Events
// ----------------------------------

$("locationSelect").addEventListener(
  "change",
  event => {

    selectedLocation = event.target.value;

    refreshDashboard();
  }
);

// First refresh
refreshDashboard();

// Refresh every 5 seconds
setInterval(refreshDashboard, 5000);

</script>

</body>
</html>
"""

  // ---------------------------------------------
  // HTTP helpers
  // ---------------------------------------------

  private def sendResponse(
                            exchange: HttpExchange,
                            status: Int,
                            contentType: String,
                            body: String
                          ): Unit = {

    val bytes = body.getBytes(StandardCharsets.UTF_8)

    exchange.getResponseHeaders.set(
      "Content-Type",
      contentType + "; charset=utf-8"
    )

    exchange.getResponseHeaders.set(
      "Cache-Control",
      "no-store, no-cache, must-revalidate"
    )

    exchange.sendResponseHeaders(status, bytes.length.toLong)

    val output = exchange.getResponseBody

    try {
      output.write(bytes)
    } finally {
      output.close()
    }
  }

  private def queryParameter(
                              exchange: HttpExchange,
                              name: String
                            ): Option[String] = {

    Option(exchange.getRequestURI.getRawQuery)
      .toSeq
      .flatMap(_.split("&").toSeq)
      .find(_.startsWith(name + "="))
      .map { pair =>
        URLDecoder.decode(
          pair.substring(name.length + 1),
          StandardCharsets.UTF_8.name()
        )
      }
  }

  // ---------------------------------------------
  // Main
  // ---------------------------------------------

  def main(args: Array[String]): Unit = {

    val database =
      args.headOption.getOrElse(ProjectConfig.DatabaseName)

    val port =
      args.lift(1)
        .flatMap(value => Try(value.toInt).toOption)
        .getOrElse(DefaultPort)

    val spark = SparkSession.builder()
      .appName("Air Quality Live Dashboard")
      .master("local[2]")
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.sql.shuffle.partitions", "4")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    // The cache contains one prepared JSON response for "All" and
    // one for every available location. HTTP requests never run Spark.
    val dashboardSnapshots =
      new AtomicReference[Map[String, String]](Map.empty[String, String])

    val refreshExecutor =
      Executors.newSingleThreadScheduledExecutor()

    val httpExecutor =
      Executors.newFixedThreadPool(4)

    def refreshDashboardCache(): Unit = {

      val startedAt = System.nanoTime()

      try {

        val freshSnapshots = dashboardData(spark, database)

        if (freshSnapshots.contains("All")) {

          // Publish the complete new snapshot atomically.
          // Requests see either the previous complete snapshot or this one.
          dashboardSnapshots.set(freshSnapshots)

          val elapsedMs =
            (System.nanoTime() - startedAt) / 1000000L

          println(
            s"[Dashboard] Cache refreshed in ${elapsedMs} ms. " +
              s"Available views: ${freshSnapshots.size}"
          )

        } else {

          println(
            "[Dashboard] Refresh returned no 'All' snapshot; " +
              "keeping the previous cache."
          )
        }

      } catch {

        case error: Exception =>

          System.err.println(
            "[Dashboard] Background refresh failed. " +
              "Keeping the last successful snapshot."
          )

          error.printStackTrace()
      }
    }

    println("[Dashboard] Loading the initial MongoDB snapshot...")
    refreshDashboardCache()

    val server = HttpServer.create(
      new InetSocketAddress("127.0.0.1", port),
      0
    )

    server.createContext(
      "/",
      new HttpHandler {

        override def handle(exchange: HttpExchange): Unit = {

          try {

            if (exchange.getRequestMethod != "GET") {

              sendResponse(
                exchange,
                405,
                "text/plain",
                "Method Not Allowed"
              )

            } else {

              val path = exchange.getRequestURI.getPath

              if (path == "/api/data") {

                val location =
                  queryParameter(exchange, "location")
                    .getOrElse("All")

                val currentSnapshots = dashboardSnapshots.get()

                currentSnapshots
                  .get(location)
                  .orElse(currentSnapshots.get("All")) match {

                  case Some(json) =>

                    sendResponse(
                      exchange,
                      200,
                      "application/json",
                      json
                    )

                  case None =>

                    sendResponse(
                      exchange,
                      503,
                      "application/json",
                      """{"error":"Dashboard data is initializing. Please retry."}"""
                    )
                }

              } else if (
                path == "/" ||
                  path == "/index.html"
              ) {

                sendResponse(
                  exchange,
                  200,
                  "text/html",
                  htmlPage
                )

              } else {

                sendResponse(
                  exchange,
                  404,
                  "text/plain",
                  "Not Found"
                )
              }
            }

          } catch {

            case error: Exception =>

              error.printStackTrace()

              val message =
                Option(error.getMessage).getOrElse(error.toString)

              try {

                sendResponse(
                  exchange,
                  500,
                  "application/json",
                  s"""{"error":${jsonString(message)}}"""
                )

              } catch {
                case _: Exception => ()
              }

          } finally {

            exchange.close()
          }
        }
      }
    )

    // Spark refreshes run on one background thread. Fixed-rate scheduling
    // never overlaps executions; if a refresh takes longer than 5 seconds,
    // the next refresh starts as soon as the current one finishes.
    refreshExecutor.scheduleAtFixedRate(
      new Runnable {
        override def run(): Unit = refreshDashboardCache()
      },
      5L,
      5L,
      TimeUnit.SECONDS
    )

    // HTTP requests only read the in-memory snapshot, so several browser
    // requests can be served concurrently without running Spark jobs.
    server.setExecutor(httpExecutor)

    Runtime.getRuntime.addShutdownHook(
      new Thread(new Runnable {

        override def run(): Unit = {

          println("Stopping Live Dashboard...")

          refreshExecutor.shutdownNow()
          httpExecutor.shutdownNow()
          server.stop(0)
          spark.stop()
        }
      })
    )

    server.start()

    println()
    println("========================================")
    println(" AIR QUALITY LIVE DASHBOARD")
    println("========================================")
    println(s"Database: $database")
    println(s"Dashboard URL: http://localhost:$port")
    println("Browser polling interval: 5 seconds")
    println("Background refresh target: every 5 seconds (no overlapping jobs)")
    println("HTTP workers: 4")
    println("Status: RUNNING")
    println("Press Ctrl+C to stop.")
    println("========================================")

    new CountDownLatch(1).await()
  }
}
