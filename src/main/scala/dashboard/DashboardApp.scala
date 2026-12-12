package dashboard

import common.ProjectConfig
import org.apache.spark.sql.{DataFrame, SparkSession}
import java.nio.file.{Files, Paths}
import java.nio.charset.StandardCharsets
import java.time.Instant
import java.util.Locale

object DashboardApp {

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

  private def escape(value: String): String = {
    value
      .replace("&", "&amp;")
      .replace("<", "&lt;")
      .replace(">", "&gt;")
      .replace("\"", "&quot;")
      .replace("'", "&#39;")
  }

  private def number(value: Double): String = {
    String.format(
      Locale.US, "%.2f", Double.box(value)
    )
  }

  def main(args: Array[String]): Unit = {

    val database =
      args.headOption.getOrElse(ProjectConfig.DatabaseName)

    val spark = SparkSession.builder()
      .appName("Air Quality Dashboard")
      .master("local[2]")
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.sql.shuffle.partitions", "4")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {

      // Load MongoDB collections

      readCollection(
        spark, database,
        ProjectConfig.ReadingsCollection
      ).createOrReplaceTempView("readings")

      readCollection(
        spark, database,
        ProjectConfig.AlertsCollection
      ).createOrReplaceTempView("alerts")

      readCollection(
        spark, database,
        ProjectConfig.StatisticsCollection
      ).createOrReplaceTempView("window_statistics")

      // General indicators

      val overview = spark.sql("""
        SELECT
          COUNT(*) AS total_readings,
          COUNT(DISTINCT sensor_id) AS total_sensors,
          COUNT(DISTINCT location) AS total_locations,
          AVG(pm25) AS avg_pm25,
          AVG(pm10) AS avg_pm10
        FROM readings
      """).first()

      val totalReadings = overview.getLong(0)
      val totalSensors = overview.getLong(1)
      val totalLocations = overview.getLong(2)

      require(
        totalReadings > 0,
        "No readings available for the dashboard."
      )

      val averagePM25 = overview.getDouble(3)
      val averagePM10 = overview.getDouble(4)

      val totalAlerts = spark.sql("""
        SELECT COUNT(DISTINCT r.reading_id)
        FROM readings r
        INNER JOIN alerts a
          ON r.reading_id = a.reading_id
      """).first().getLong(0)

      val alertPercentage =
        totalAlerts * 100.0 / totalReadings

      // Pollution by location

      val locations = spark.sql("""
        SELECT
          location,
          COUNT(*) AS reading_count,
          ROUND(AVG(pm25), 2) AS avg_pm25,
          ROUND(AVG(pm10), 2) AS avg_pm10
        FROM readings
        GROUP BY location
        ORDER BY avg_pm25 DESC
      """).collect()

      val chartMax = (
        locations.flatMap(row =>
          Seq(row.getDouble(2), row.getDouble(3))
        ) :+ 1.0
        ).max

      val locationCharts = locations.map { row =>

        val location = escape(row.getString(0))
        val pm25 = row.getDouble(2)
        val pm10 = row.getDouble(3)

        val width25 =
          (pm25 / chartMax * 100).toInt

        val width10 =
          (pm10 / chartMax * 100).toInt

        s"""
          <h3>$location</h3>

          <p>PM2.5: ${number(pm25)}</p>
          <div class="track">
            <div class="bar pm25"
                 style="width:$width25%"></div>
          </div>

          <p>PM10: ${number(pm10)}</p>
          <div class="track">
            <div class="bar pm10"
                 style="width:$width10%"></div>
          </div>
        """
      }.mkString

      // Alert types

      val alertRows = spark.sql("""
        SELECT
          location,
          alert_type,
          COUNT(*) AS alert_count
        FROM alerts
        GROUP BY location, alert_type
        ORDER BY alert_count DESC
      """).collect().map { row =>

        s"""
          <tr>
            <td>${escape(row.getString(0))}</td>
            <td>${escape(row.getString(1))}</td>
            <td>${row.getLong(2)}</td>
          </tr>
        """
      }.mkString

      // Latest window statistics

      val windowRows = spark.sql("""
        SELECT
          location,
          CAST(window_start AS STRING),
          CAST(window_end AS STRING),
          reading_count,
          avg_pm25,
          avg_pm10
        FROM window_statistics
        ORDER BY window_start DESC, location
        LIMIT 20
      """).collect().map { row =>

        s"""
          <tr>
            <td>${escape(row.getString(0))}</td>
            <td>${escape(row.getString(1))}</td>
            <td>${escape(row.getString(2))}</td>
            <td>${row.getLong(3)}</td>
            <td>${number(row.getDouble(4))}</td>
            <td>${number(row.getDouble(5))}</td>
          </tr>
        """
      }.mkString

      // Generate HTML dashboard

      val html = s"""
<!DOCTYPE html>
<html lang="en">

<head>
<meta charset="UTF-8">
<meta name="viewport"
      content="width=device-width, initial-scale=1">

<title>Air Quality Dashboard</title>

<style>

body {
  font-family: Arial, sans-serif;
  background: #f1f5f9;
  color: #1e293b;
  margin: 0;
}

header {
  background: #10263b;
  color: white;
  padding: 30px;
}

main {
  max-width: 1200px;
  margin: auto;
  padding: 25px;
}

.cards {
  display: grid;
  grid-template-columns:
    repeat(auto-fit, minmax(180px, 1fr));
  gap: 15px;
}

.card, section {
  background: white;
  padding: 22px;
  border-radius: 12px;
  box-shadow: 0 3px 12px #0000000d;
}

.card strong {
  display: block;
  font-size: 30px;
  color: #0891b2;
  margin-top: 12px;
}

section {
  margin-top: 25px;
  overflow-x: auto;
}

.track {
  background: #e2e8f0;
  height: 22px;
  border-radius: 5px;
  overflow: hidden;
}

.bar {
  height: 100%;
  border-radius: 5px;
}

.pm25 {
  background: #0891b2;
}

.pm10 {
  background: #6366f1;
}

.alert {
  color: #dc2626;
}

table {
  width: 100%;
  border-collapse: collapse;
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
  <p>Simulated sensor data | Batch snapshot</p>
</header>

<main>

  <p>Database: ${escape(database)}</p>
  <p>Generated at: ${Instant.now()} (UTC)</p>

  <div class="cards">

    <div class="card">
      Total Readings
      <strong>$totalReadings</strong>
    </div>

    <div class="card">
      Active Sensors
      <strong>$totalSensors</strong>
    </div>

    <div class="card">
      Locations
      <strong>$totalLocations</strong>
    </div>

    <div class="card">
      Average PM2.5
      <strong>${number(averagePM25)}</strong>
    </div>

    <div class="card">
      Average PM10
      <strong>${number(averagePM10)}</strong>
    </div>

    <div class="card">
      Pollution Alerts
      <strong>$totalAlerts</strong>
    </div>

  </div>

  <section>
    <h2>Pollution by Location</h2>
    <p>PM2.5 and PM10 - shared chart scale</p>
    $locationCharts
  </section>

  <section>
    <h2>Pollution Alert Rate</h2>

    <h1 class="alert">
      ${number(alertPercentage)}%
    </h1>

    <div class="track">
      <div class="bar"
           style="background:#dc2626;
           width:${number(alertPercentage)}%">
      </div>
    </div>

    <p>
      $totalAlerts of $totalReadings readings
      generated pollution alerts.
    </p>
  </section>

  <section>
    <h2>Pollution Alerts</h2>

    <table>
      <tr>
        <th>Location</th>
        <th>Alert Type</th>
        <th>Count</th>
      </tr>

      $alertRows

    </table>
  </section>

  <section>
    <h2>Latest Window Statistics (UTC)</h2>

    <table>
      <tr>
        <th>Location</th>
        <th>Window Start</th>
        <th>Window End</th>
        <th>Readings</th>
        <th>Average PM2.5</th>
        <th>Average PM10</th>
      </tr>

      $windowRows

    </table>
  </section>

</main>

<footer>
  Real-Time Air Quality Monitoring and Analysis
  <br>
  Apache Spark | MongoDB | Apache Kafka | Scala
</footer>

</body>
</html>
"""

      // Save the generated dashboard

      val output = Paths.get(
        System.getProperty("user.home"),
        ".airquality-bigdata",
        "dashboard",
        "air-quality-dashboard.html"
      )

      Files.createDirectories(output.getParent)

      Files.write(
        output,
        html.getBytes(StandardCharsets.UTF_8)
      )

      println(s"Dashboard generated: $output")
      println("DASHBOARD CREATED SUCCESSFULLY!")

    } finally {
      spark.stop()
    }
  }
}