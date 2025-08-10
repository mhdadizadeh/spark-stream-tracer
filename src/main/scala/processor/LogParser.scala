package processor

import io.circe.parser._
import scala.collection.JavaConverters._
import config.LogPatterns

// Contains static methods for parsing and extracting data from log messages.
object LogParser {

  // Extracts HDFS destination path and runId from log message.
  // Uses regex from LogPatterns for flexibility.
  // Returns (runId, filePath) if found.
  def extractFilePathAndRunId(log: String, hdfsWriteRegex: String): Option[(String, String)] = {
    val pattern = hdfsWriteRegex.r // Convert String regex to scala.util.matching.Regex
    pattern.findFirstMatchIn(log).map { m =>
      val runId = m.group(1)
      val fullPath = m.group(2)
      // Clean up path if it includes ": duration" suffix (from HDFS log pattern)
      val cleanPath = fullPath.stripSuffix(": duration")
      runId -> cleanPath
    }
  }

  // Extracts specified JSON keys from a log message part.
  // Specifically designed for Spark StreamingQueryProgress logs.
  // Returns a Map of key -> Option[String] values.
  def extractJsonKeysFromMessage(
                                  message: String,
                                  keyword: String, // e.g., "--STREAMING-QUERY-PROGRESS--"
                                  keys: List[String] // e.g., "batchId", "numInputRows", "runId"
                                ): Map[String, Option[String]] = {

    val keywordIndex = message.indexOf(keyword)
    if (keywordIndex == -1) return Map.empty

    val jsonPart = message.substring(keywordIndex + keyword.length).trim

    val firstBrace = jsonPart.indexOf('{')
    val lastBrace = jsonPart.lastIndexOf('}')
    if (firstBrace == -1 || lastBrace == -1 || lastBrace <= firstBrace) return Map.empty

    val jsonString = jsonPart.substring(firstBrace, lastBrace + 1)

    parse(jsonString) match {
      case Left(error) =>
        println(s"LogParser: JSON parse error: $error") // Using println for now, will replace with proper logger
        Map.empty
      case Right(json) =>
        val cursor = json.hcursor
        // Ensure "runId" (which is "id" in JSON) is always processed
        val allKeysToExtract = keys.distinct // Remove duplicates if "runId" is already in keys

        allKeysToExtract.map { key =>
          val jsonKey = key match {
            case "runId" => "id" // Map "runId" in our model to "id" in Spark's JSON
            case _ => key
          }
          val valueOpt = key match {
            case "batchId" | "numInputRows" =>
              // These are top-level fields
              cursor.get[String](jsonKey).toOption
                .orElse(cursor.downField(jsonKey).focus.flatMap(_.asString))
                .orElse(cursor.downField(jsonKey).focus.map(_.noSpaces)) // Fallback to stringify if not primitive
            case "startOffset" | "endOffset" =>
              // These are nested within the first element of the "sources" array
              cursor.downField("sources").downArray.downField(jsonKey).focus.map(_.noSpaces)
            case "runId" => // Explicitly handle runId (mapped to "id") as a top-level field
              cursor.get[String](jsonKey).toOption
                .orElse(cursor.downField(jsonKey).focus.flatMap(_.asString))
                .orElse(cursor.downField(jsonKey).focus.map(_.noSpaces))
            case _ =>
              // For any other key, try to find it directly
              cursor.get[String](key).toOption
                .orElse(cursor.downField(key).focus.flatMap(_.asString))
                .orElse(cursor.downField(key).focus.map(_.noSpaces))
          }
          key -> valueOpt
        }.toMap
    }
  }
}