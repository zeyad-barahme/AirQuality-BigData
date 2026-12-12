package storage

import common.ProjectConfig
import com.mongodb.client.MongoClients
import org.bson.Document

object MongoDBTest {

  def main(args: Array[String]): Unit = {

    println("Connecting to MongoDB...")
    println(s"URI: ${ProjectConfig.MongoUri}")

    val client = MongoClients.create(ProjectConfig.MongoUri)

    try {
      val database =
        client.getDatabase(ProjectConfig.DatabaseName)

      val result =
        database.runCommand(new Document("ping", 1))

      println("MongoDB connection successful!")
      println(s"Database: ${database.getName}")
      println(s"Ping result: ${result.toJson()}")

    } finally {
      client.close()
      println("MongoDB connection closed.")
    }
  }
}