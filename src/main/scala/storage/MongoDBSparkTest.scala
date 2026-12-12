package storage

import common.ProjectConfig
import org.apache.spark.sql.SparkSession
import java.util.UUID

object MongoDBSparkTest {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("MongoDB Spark Test")
      .master("local[2]")
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.sql.shuffle.partitions", "4")
      .config("spark.mongodb.write.connection.uri",
        ProjectConfig.MongoUri)
      .config("spark.mongodb.read.connection.uri",
        ProjectConfig.MongoUri)
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    import spark.implicits._

    val testCollection =
      "spark_test_" + UUID.randomUUID().toString.replace("-", "")

    try {

      println(s"Spark version: ${spark.version}")

      val testData = Seq(
        ("TEST001", "Nablus", 35.5, 70.0),
        ("TEST002", "Jenin", 82.0, 160.0)
      ).toDF(
        "reading_id",
        "location",
        "pm25",
        "pm10"
      )

      println("Test data:")
      testData.show(false)

      testData.write
        .format("mongodb")
        .mode("append")
        .option("database", ProjectConfig.DatabaseName)
        .option("collection", testCollection)
        .save()

      println("Data written successfully!")

      val savedData = spark.read
        .format("mongodb")
        .option("database", ProjectConfig.DatabaseName)
        .option("collection", testCollection)
        .option(
          "partitioner",
          "com.mongodb.spark.sql.connector.read.partitioner.SinglePartitionPartitioner"
        )
        .load()

      println("Data retrieved from MongoDB:")

      savedData.show(false)

      val count = savedData.count()

      println(s"Total saved readings: $count")

      require(count == 2, "Unexpected number of readings!")

      println(s"Test collection: $testCollection")
      println("Spark and MongoDB integration successful!")

    } finally {
      spark.stop()
    }
  }
}