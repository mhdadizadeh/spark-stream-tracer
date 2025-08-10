package state

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CopyOnWriteArrayList
import scala.collection.JavaConverters._ // For implicit conversions to Scala collections

// Manages HDFS file paths grouped by runId.
// Uses ConcurrentHashMap for thread-safe access to runId-to-list mappings.
// Uses CopyOnWriteArrayList for thread-safe list operations within each mapping.
class ConcurrentRunIdFileManager extends RunIdFileManager {

  // Map to store runId -> list of file paths.
  // scala.collection.concurrent.Map is the Scala wrapper for ConcurrentHashMap,
  // providing more idiomatic Scala methods while retaining concurrency safety.
  private val filesMap: scala.collection.concurrent.Map[String, CopyOnWriteArrayList[String]] =
    new ConcurrentHashMap[String, CopyOnWriteArrayList[String]]().asScala

  // Adds a file path to the list associated with a given runId.
  // getOrElseUpdate is thread-safe on ConcurrentHashMap.
  // add on CopyOnWriteArrayList is thread-safe.
  override def addFilePath(runId: String, filePath: String): Unit = {
    filesMap.getOrElseUpdate(runId, new CopyOnWriteArrayList[String]()) // Get or create a thread-safe list
      .add(filePath) // Add the file path to the list
    // println(s"RunIdFileManager: Added '$filePath' for runId '$runId'.") // Debug
  }

  // Retrieves and removes all file paths for a given runId.
  // Returns None if the runId is not found.
  override def getAndRemoveFilePaths(runId: String): Option[List[String]] = {
    // remove is thread-safe on ConcurrentHashMap.
    val removedList = filesMap.remove(runId)
    // Convert CopyOnWriteArrayList to immutable Scala List for return.
    removedList.map(_.asScala.toList)
    // println(s"RunIdFileManager: Retrieved and removed files for runId '$runId'.") // Debug
  }

  // Checks if a runId exists in the manager.
  override def containsRunId(runId: String): Boolean = {
    filesMap.contains(runId) // `contains` on Scala's concurrent map is thread-safe.
  }

  // Clears all entries from the manager.
  override def clear(): Unit = {
    filesMap.clear() // `clear` on Scala's concurrent map is thread-safe.
    // println("RunIdFileManager: All entries cleared.") // Debug
  }
}