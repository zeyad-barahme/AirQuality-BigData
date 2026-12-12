
package bloom

import scala.collection.mutable

class ExactDuplicateDetector extends Serializable {

  private val seenIds = mutable.HashSet.empty[String]

  def add(id: String): Unit = {
    seenIds.add(id)
  }

  def contains(id: String): Boolean = {
    seenIds.contains(id)
  }

  def checkAndAdd(id: String): Boolean = {
    !seenIds.add(id)
  }

  def size: Int = {
    seenIds.size
  }

  def clear(): Unit = {
    seenIds.clear()
  }
}
