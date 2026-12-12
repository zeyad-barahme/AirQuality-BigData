package storage

import common.ProjectConfig
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

object MongoDBStorage {

  private def writeToMongo(
                            data: DataFrame,
                            collection: String,
                            database: String
                          ): Unit = {

    data.write
      .format("mongodb")
      .mode("append")
      .option("connection.uri", ProjectConfig.MongoUri)
      .option("database", database)
      .option("collection", collection)
      .option("operationType", "replace")
      .option("idFieldList", "_id")
      .option("upsertDocument", "true")
      .save()
  }

  def saveReadings(
                    readings: DataFrame,
                    database: String = ProjectConfig.DatabaseName
                  ): Unit = {

    val data = readings
      .withColumn("_id", col("reading_id"))

    writeToMongo(
      data,
      ProjectConfig.ReadingsCollection,
      database
    )
  }

  def saveAlerts(
                  alerts: DataFrame,
                  database: String = ProjectConfig.DatabaseName
                ): Unit = {

    val data = alerts
      .withColumn("_id", col("alert_id"))

    writeToMongo(
      data,
      ProjectConfig.AlertsCollection,
      database
    )
  }

  def saveStatistics(
                      statistics: DataFrame,
                      database: String = ProjectConfig.DatabaseName
                    ): Unit = {

    val data = statistics.withColumn(
      "_id",
      concat_ws(
        "|",
        col("location"),
        col("window_start").cast("long"),
        col("window_end").cast("long")
      )
    )

    writeToMongo(
      data,
      ProjectConfig.StatisticsCollection,
      database
    )
  }
}