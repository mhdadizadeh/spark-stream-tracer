package state

import scala.collection.mutable.ListBuffer

trait RunIdFileManager {
  def addFilePath(runId: String, filePath: String): Unit
  def getAndRemoveFilePaths(runId: String): Option[List[String]] // Changed to Option[List] for safety
  def containsRunId(runId: String): Boolean
  def clear(): Unit
}