
package bloom

class HybridDuplicateDetector(
                               val expectedElements: Int,
                               val falsePositiveProbability: Double
                             ) extends Serializable {

  private val bloomFilter =
    new BloomFilter(
      expectedElements,
      falsePositiveProbability
    )

  private val exactDetector =
    new ExactDuplicateDetector

  private var falsePositives: Long = 0L
  private var duplicates: Long = 0L

  def checkAndAdd(id: String): Boolean = {

    val possibleDuplicate =
      bloomFilter.mightContain(id)

    if (possibleDuplicate && exactDetector.contains(id)) {

      duplicates += 1
      true

    } else {

      if (possibleDuplicate) {
        falsePositives += 1
      }

      bloomFilter.add(id)
      exactDetector.add(id)

      false
    }
  }

  def uniqueCount: Int =
    exactDetector.size

  def duplicateCount: Long =
    duplicates

  def falsePositiveCount: Long =
    falsePositives

  def bloomMemoryBytes: Long =
    bloomFilter.memoryUsageBytes

  def clear(): Unit = {
    bloomFilter.clear()
    exactDetector.clear()
    falsePositives = 0L
    duplicates = 0L
  }
}
