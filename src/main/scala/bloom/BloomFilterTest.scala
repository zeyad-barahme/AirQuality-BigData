
package bloom

object BloomFilterTest {

  def main(args: Array[String]): Unit = {

    val bloom = new BloomFilter(20000, 0.01)
    val exact = new ExactDuplicateDetector()

    val readingIds = Seq(
      "R001",
      "R002",
      "R003",
      "R001",
      "R004",
      "R002",
      "R005",
      "R003"
    )

    println("===== Bloom Filter Test =====")
    println(s"Bit Array Size: ${bloom.bitSize} bits")
    println(s"Hash Functions: ${bloom.numHashFunctions}")
    println(s"Bit Array Memory: ${bloom.memoryUsageBytes} bytes")

    println()
    println("Reading ID\tBloom Filter\tExact Detection")

    var truePositives = 0
    var trueNegatives = 0
    var falsePositives = 0
    var falseNegatives = 0

    readingIds.foreach { id =>

      val bloomResult = bloom.checkAndAdd(id)
      val exactResult = exact.checkAndAdd(id)

      if (bloomResult && exactResult)
        truePositives += 1
      else if (!bloomResult && !exactResult)
        trueNegatives += 1
      else if (bloomResult && !exactResult)
        falsePositives += 1
      else
        falseNegatives += 1

      val bloomStatus =
        if (bloomResult) "Duplicate" else "New"

      val exactStatus =
        if (exactResult) "Duplicate" else "New"

      println(s"$id\t\t$bloomStatus\t\t$exactStatus")
    }

    println()
    println("===== Test Results =====")
    println(s"Total Readings: ${readingIds.size}")
    println(s"Unique Readings: ${exact.size}")
    println(s"True Positives: $truePositives")
    println(s"True Negatives: $trueNegatives")
    println(s"False Positives: $falsePositives")
    println(s"False Negatives: $falseNegatives")

    assert(exact.size == 5)
    assert(truePositives + falseNegatives == 3)
    assert(falseNegatives == 0)

    println("All assertions passed!")
  }
}
