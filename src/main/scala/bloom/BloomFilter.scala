
package bloom

import java.util.BitSet
import scala.util.hashing.MurmurHash3

class BloomFilter(
                   val expectedElements: Int,
                   val falsePositiveProbability: Double
                 ) extends Serializable {

  require(expectedElements > 0)
  require(
    falsePositiveProbability > 0.0 &&
      falsePositiveProbability < 1.0
  )

  // Calculate bit array size
  val bitSize: Int = math.ceil(
    -expectedElements.toDouble *
      math.log(falsePositiveProbability) /
      math.pow(math.log(2), 2)
  ).toInt

  // Calculate number of hash functions
  val numHashFunctions: Int = math.max(
    1,
    math.round(
      bitSize.toDouble / expectedElements *
        math.log(2)
    ).toInt
  )

  private val bitArray = new BitSet(bitSize)

  // Generate hash positions using double hashing
  private def hashPositions(id: String): Array[Int] = {
    val hash1 = MurmurHash3.stringHash(id, 42)
    val hash2 = MurmurHash3.stringHash(id, 123)

    Array.tabulate(numHashFunctions) { i =>
      val combinedHash =
        hash1.toLong + i.toLong * hash2.toLong

      Math.floorMod(
        combinedHash,
        bitSize.toLong
      ).toInt
    }
  }

  // Insert a reading ID
  def add(id: String): Unit = {
    hashPositions(id).foreach { position =>
      bitArray.set(position)
    }
  }

  // Check if a reading ID might exist
  def mightContain(id: String): Boolean = {
    hashPositions(id).forall { position =>
      bitArray.get(position)
    }
  }

  // Detect a possible duplicate and insert
  def checkAndAdd(id: String): Boolean = {
    val possibleDuplicate = mightContain(id)
    add(id)
    possibleDuplicate
  }

  // Bit array storage size in bytes
  def memoryUsageBytes: Long = {
    bitArray.size().toLong / 8
  }

  // Theoretical false positive rate
  def estimatedFalsePositiveRate(
                                  insertedElements: Int
                                ): Double = {
    math.pow(
      1 - math.exp(
        -numHashFunctions.toDouble *
          insertedElements / bitSize
      ),
      numHashFunctions
    )
  }

  // Reset the Bloom Filter
  def clear(): Unit = {
    bitArray.clear()
  }
}
