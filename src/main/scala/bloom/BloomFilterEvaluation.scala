
package bloom

import scala.io.Source
import scala.util.Random
import java.util.UUID
import java.io.{File, PrintWriter}
import org.apache.spark.util.SizeEstimator

object BloomFilterEvaluation {

  // Load reading IDs from the JSONL dataset
  def loadReadingIds(path: String): Vector[String] = {

    val source = Source.fromFile(path, "UTF-8")

    val idPattern =
      "\"reading_id\"\\s*:\\s*\"([^\"]+)\"".r

    try {
      source.getLines()
        .filter(_.trim.nonEmpty)
        .map { line =>
          idPattern.findFirstMatchIn(line)
            .map(_.group(1))
            .getOrElse {
              throw new IllegalArgumentException(
                s"Missing reading_id: $line"
              )
            }
        }
        .toVector
    } finally {
      source.close()
    }
  }

  // Generate reproducible synthetic reading IDs
  def generateReadingIds(
                          total: Int,
                          duplicateCount: Int
                        ): Vector[String] = {

    require(total > 0)
    require(duplicateCount >= 0)
    require(duplicateCount < total)

    val random = new Random(42)

    val uniqueIds = Vector.fill(
      total - duplicateCount
    ) {
      new UUID(
        random.nextLong(),
        random.nextLong()
      ).toString
    }

    val duplicates = Vector.fill(duplicateCount) {
      uniqueIds(random.nextInt(uniqueIds.size))
    }

    random.shuffle(uniqueIds ++ duplicates)
  }

  // Measure median execution time in milliseconds
  def measureTime(
                   operation: => Unit
                 ): Double = {

    // JVM warm-up
    (1 to 3).foreach { _ =>
      operation
    }

    val times = (1 to 10).map { _ =>
      val start = System.nanoTime()

      operation

      val end = System.nanoTime()

      (end - start) / 1000000.0
    }.sorted

    (times(4) + times(5)) / 2.0
  }

  def evaluate(
                datasetName: String,
                ids: Vector[String],
                expectedElements: Int,
                targetFpr: Double
              ): String = {

    val bloom = new BloomFilter(
      expectedElements,
      targetFpr
    )

    val exact = new ExactDuplicateDetector()

    var tp = 0
    var tn = 0
    var fp = 0
    var fn = 0

    // Compare predictions against exact detection
    ids.foreach { id =>

      val bloomResult = bloom.checkAndAdd(id)
      val exactResult = exact.checkAndAdd(id)

      if (bloomResult && exactResult)
        tp += 1
      else if (!bloomResult && !exactResult)
        tn += 1
      else if (bloomResult && !exactResult)
        fp += 1
      else
        fn += 1
    }

    val fpr =
      if (fp + tn == 0) 0.0
      else fp.toDouble / (fp + tn)

    val accuracy =
      (tp + tn).toDouble / ids.size

    val theoreticalFpr =
      bloom.estimatedFalsePositiveRate(exact.size)

    // Estimate full detector memory usage
    val bloomMemory = SizeEstimator.estimate(bloom)
    val exactMemory = SizeEstimator.estimate(exact)

    // Benchmark Bloom Filter separately
    val bloomTime = measureTime {
      val detector = new BloomFilter(
        expectedElements,
        targetFpr
      )

      ids.foreach { id =>
        detector.checkAndAdd(id)
      }
    }

    // Benchmark Exact Detection separately
    val exactTime = measureTime {
      val detector = new ExactDuplicateDetector()

      ids.foreach { id =>
        detector.checkAndAdd(id)
      }
    }

    val memorySaving =
      (1.0 - bloomMemory.toDouble / exactMemory) * 100

    println()
    println("========================================")
    println(s"Dataset: $datasetName")
    println("========================================")

    println(s"Total Readings: ${ids.size}")
    println(s"Unique Readings: ${exact.size}")
    println(s"Actual Duplicates: ${tp + fn}")

    println(s"Expected Elements: $expectedElements")
    println(s"Bit Array Size: ${bloom.bitSize}")
    println(s"Hash Functions: ${bloom.numHashFunctions}")

    println(s"True Positives: $tp")
    println(s"True Negatives: $tn")
    println(s"False Positives: $fp")
    println(s"False Negatives: $fn")

    println(f"Target FPR: ${targetFpr * 100}%.4f%%")
    println(f"Observed FPR: ${fpr * 100}%.4f%%")
    println(
      f"Final Theoretical FPR: ${theoreticalFpr * 100}%.4f%%"
    )

    println(f"Accuracy: ${accuracy * 100}%.4f%%")

    println(
      s"Bloom Bit Array: ${bloom.memoryUsageBytes} bytes"
    )

    println(s"Bloom Memory: $bloomMemory bytes")
    println(s"Exact Memory: $exactMemory bytes")

    println(f"Memory Saving: $memorySaving%.2f%%")

    println(f"Bloom Execution Time: $bloomTime%.4f ms")
    println(f"Exact Execution Time: $exactTime%.4f ms")

    assert(fn == 0)
    assert(tp + tn + fp + fn == ids.size)

    Seq(
      datasetName,
      ids.size,
      exact.size,
      tp + fn,
      expectedElements,
      targetFpr,
      bloom.bitSize,
      bloom.numHashFunctions,
      tp,
      tn,
      fp,
      fn,
      fpr,
      theoreticalFpr,
      accuracy,
      bloom.memoryUsageBytes,
      bloomMemory,
      exactMemory,
      memorySaving,
      bloomTime,
      exactTime
    ).mkString(",")
  }

  def main(args: Array[String]): Unit = {

    val sampleIds = loadReadingIds(
      "data/sample_readings.jsonl"
    )

    val syntheticIds = generateReadingIds(
      20000,
      2000
    )

    val results = Vector(

      evaluate(
        "Project_Sample_100",
        sampleIds,
        sampleIds.size,
        0.01
      ),

      evaluate(
        "Synthetic_20000",
        syntheticIds,
        20000,
        0.01
      ),

      evaluate(
        "Synthetic_20000_FPR_5",
        syntheticIds,
        20000,
        0.05
      ),

      evaluate(
        "Synthetic_20000_FPR_0.1",
        syntheticIds,
        20000,
        0.001
      )
    )

    val directory = new File("results")
    directory.mkdirs()

    val writer = new PrintWriter(
      new File(directory, "bloom_evaluation.csv")
    )

    try {

      writer.println(
        "dataset,total_readings,unique_readings," +
          "actual_duplicates,expected_elements," +
          "target_fpr,bit_array_size,hash_functions," +
          "tp,tn,fp,fn,observed_fpr," +
          "final_theoretical_fpr,accuracy," +
          "bit_array_bytes,bloom_memory_bytes," +
          "exact_memory_bytes,memory_saving_percent," +
          "bloom_time_ms,exact_time_ms"
      )

      results.foreach { result =>
        writer.println(result)
      }

    } finally {
      writer.close()
    }

    println()
    println("Evaluation completed successfully!")
    println("Results saved to results/bloom_evaluation.csv")
  }
}
