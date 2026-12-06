name := "AirQuality-BigData"

version := "1.0.0"

scalaVersion := "2.12.18"

libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-core" % "3.5.8",
  "org.apache.spark" %% "spark-sql" % "3.5.8",
  "org.apache.spark" %% "spark-sql-kafka-0-10" % "3.5.8",
  "org.mongodb.spark" %% "mongo-spark-connector" % "10.7.0"
)