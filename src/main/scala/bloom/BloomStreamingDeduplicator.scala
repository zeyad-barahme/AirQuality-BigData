
package bloom

import common.ProjectConfig
import org.apache.spark.sql.{DataFrame, Encoder, Encoders, Row}
import org.apache.spark.sql.streaming.{
  GroupState,
  GroupStateTimeout,
  OutputMode
}
import scala.util.hashing.MurmurHash3

object BloomStreamingDeduplicator {

  private val NumberOfBuckets = 16

  private val ExpectedPerBucket =
    math.ceil(
      ProjectConfig.TotalReadings.toDouble / NumberOfBuckets
    ).toInt

  private val TargetFPR = 0.01

  def removeDuplicates(readings: DataFrame): DataFrame = {

    val spark = readings.sparkSession
    import spark.implicits._

    implicit val rowEncoder: Encoder[Row] =
      Encoders.row(readings.schema)

    implicit val stateEncoder: Encoder[HybridDuplicateDetector] =
      Encoders.kryo[HybridDuplicateDetector]

    readings
      .as[Row]
      .groupByKey { row =>
        val id = row.getAs[String]("reading_id")

        Math.floorMod(
          MurmurHash3.stringHash(id),
          NumberOfBuckets
        )
      }
      .flatMapGroupsWithState[HybridDuplicateDetector, Row](
        OutputMode.Append(),
        GroupStateTimeout.NoTimeout()
      ) {
        (
          _: Int,
          rows: Iterator[Row],
          state: GroupState[HybridDuplicateDetector]
        ) =>

          val detector = state.getOption.getOrElse(
            new HybridDuplicateDetector(
              ExpectedPerBucket,
              TargetFPR
            )
          )

          val uniqueRows = rows.filter { row =>
            val id = row.getAs[String]("reading_id")
            !detector.checkAndAdd(id)
          }.toVector

          state.update(detector)

          uniqueRows.iterator
      }
      .toDF()
  }
}
