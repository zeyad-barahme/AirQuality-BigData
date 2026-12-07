
package bloom

import scala.collection.mutable

class ExactDuplicateDetector extends Serializable {

  // Store all unique reading IDs
  private val seenIds = mutable.HashSet.empty[String]

  // Add a reading ID
  def add(id: String): Unit = {
    seenIds.add(id)
  }

  // Check whether a reading ID already exists
  def contains(id: String): Boolean = {
    seenIds.contains(id)
  }

  // Check for a duplicate and insert the ID
  def checkAndAdd(id: String): Boolean = {
    !seenIds.add(id)
  }

  // Return the number of unique reading IDs
  def size: Int = {
    seenIds.size
  }

  // Clear all stored reading IDs
  def clear(): Unit = {
    seenIds.clear()
  }
}
