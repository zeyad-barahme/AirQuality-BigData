
package bloom

object HybridDuplicateDetectorTest {

  def main(args: Array[String]): Unit = {

    val detector = new HybridDuplicateDetector(
      expectedElements = 100,
      falsePositiveProbability = 0.01
    )

    val readings = Seq(
      "R001",
      "R002",
      "R003",
      "R001",
      "R004",
      "R002",
      "R005",
      "R003"
    )

    readings.foreach { id =>
      val duplicate = detector.checkAndAdd(id)

      println(
        s"$id -> ${if (duplicate) "Duplicate" else "Unique"}"
      )
    }

    assert(detector.uniqueCount == 5)
    assert(detector.duplicateCount == 3)

    println("\n===== Hybrid Detection Results =====")
    println(s"Total readings: ${readings.size}")
    println(s"Unique readings: ${detector.uniqueCount}")
    println(s"Duplicates: ${detector.duplicateCount}")
    println(s"Bloom false positives: ${detector.falsePositiveCount}")

    // Force Bloom Filter saturation to test exact verification
    val collisionDetector =
      new HybridDuplicateDetector(1, 0.9)

    (1 to 100).foreach { i =>
      assert(!collisionDetector.checkAndAdd(s"ID-$i"))
    }

    assert(collisionDetector.uniqueCount == 100)
    assert(collisionDetector.falsePositiveCount > 0)
    assert(collisionDetector.duplicateCount == 0)

    (1 to 100).foreach { i =>
      assert(collisionDetector.checkAndAdd(s"ID-$i"))
    }

    assert(collisionDetector.duplicateCount == 100)

    println("False positive verification passed.")

    detector.clear()

    assert(detector.uniqueCount == 0)
    assert(detector.duplicateCount == 0)
    assert(detector.falsePositiveCount == 0)
    assert(!detector.checkAndAdd("R001"))

    println("Clear test passed.")
    println("All hybrid detection tests passed!")
  }
}
