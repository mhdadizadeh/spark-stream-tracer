import io.circe.parser._

object KafkaToHdfsLogProcessor {
  def extractJsonKeysFromMessage(
                                  message: String,
                                  keyword: String,
                                  keys: List[String]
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
        println(s"JSON parse error: $error")
        Map.empty
      case Right(json) =>
        val cursor = json.hcursor
        keys.map { key =>
          val valueOpt = key match {
            case "batchId" | "numInputRows" =>
              // These are top-level fields
              cursor.get[String](key).toOption
                .orElse(cursor.downField(key).focus.flatMap(_.asString))
                .orElse(cursor.downField(key).focus.map(_.noSpaces)) // Fallback to stringify if it's not a primitive type
            case "startOffset" | "endOffset" =>
              // These are nested within the first element of the "sources" array
              cursor.downField("sources").downArray.downField(key).focus.map(_.noSpaces)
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
