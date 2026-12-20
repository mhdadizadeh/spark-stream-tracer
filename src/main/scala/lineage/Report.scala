package lineage

import java.net.URI
import java.util.UUID
import scala.collection.mutable
import scala.util.Try

sealed trait SourceManifest
object SourceManifest {
  final case class Exact(lines: Vector[String]) extends SourceManifest
  case object Compacted extends SourceManifest
  case object Missing extends SourceManifest
  case object LimitExceeded extends SourceManifest
}

object Report {
  private val MaxExactJsonInteger = 9007199254740991L
  private case class Offset(source: Int, topic: String, partition: Int, start: Option[Long], end: Option[Long]) {
    def json: ujson.Value = ujson.Obj(
      "sourceIndex" -> source, "topic" -> topic, "partition" -> partition,
      "startInclusive" -> start.fold[ujson.Value](ujson.Null)(n => ujson.Str(n.toString)),
      "endExclusive" -> end.fold[ujson.Value](ujson.Null)(n => ujson.Str(n.toString))
    )
  }
  private case class Batch(runs: Set[String], offsets: Vector[Offset], sourceCount: Int, conflict: Boolean)

  private def uuid(s: String): String = {
    val parsed = UUID.fromString(s).toString
    require(parsed.equalsIgnoreCase(s), "invalid query or run UUID")
    parsed
  }

  private def uri(s: String): URI = {
    val path = URI.create(s).normalize()
    require(path.isAbsolute && !path.isOpaque && Option(path.getPath).exists(_.startsWith("/")) &&
      path.getRawQuery == null && path.getRawFragment == null && path.getUserInfo == null,
      "expected an absolute filesystem URI")
    path
  }
  private def sameFs(a: URI, b: URI): Boolean =
    a.getScheme == b.getScheme && a.getAuthority == b.getAuthority
  private def pathOf(a: URI): String =
    new URI(null, null, a.getPath, null).normalize().getPath.reverse.dropWhile(_ == '/').reverse

  private def long(v: ujson.Value): Long = {
    val value = v match {
      case ujson.Str(s) => s.toLong
      case ujson.Num(n) if n >= 0 && n <= MaxExactJsonInteger && n == n.toLong.toDouble => n.toLong
      case _ => throw new IllegalArgumentException("expected a safe nonnegative integer")
    }
    require(value >= 0, "negative integer")
    value
  }

  private def decodeOffsets(json: ujson.Value): Map[(String, Int), Long] = {
    val value = json match {
      case ujson.Str(s) => ujson.read(s)
      case v => v
    }
    if (value == ujson.Null) Map.empty
    else value.obj.iterator.flatMap { case (topic, partitions) =>
      require(topic.matches("[a-zA-Z0-9._-]+"), "invalid Kafka topic")
      partitions.obj.iterator.map { case (partition, offset) =>
        val index = partition.toInt
        require(index >= 0 && index.toString == partition, "invalid Kafka partition")
        (topic -> index) -> long(offset)
      }
    }.toMap
  }

  private def sources(event: ujson.Value): Vector[Offset] =
    event("sources").arr.iterator.zipWithIndex.flatMap { case (source, index) =>
      require(source("description").str.startsWith("Kafka"), "unsupported source type")
      val start = decodeOffsets(source("startOffset"))
      val end = decodeOffsets(source("endOffset"))
      (start.keySet ++ end.keySet).toVector.sorted.map { case (topic, partition) =>
        val first = start.get(topic -> partition)
        val until = end.get(topic -> partition)
        require((for (a <- first; b <- until) yield a <= b).getOrElse(true), "offsets reversed")
        Offset(index, topic, partition, first, until)
      }
    }.toVector

  private def inspectManifest(root: URI, manifest: SourceManifest): (Option[Vector[String]], String) =
    manifest match {
      case SourceManifest.Compacted => (None, "compacted_manifest")
      case SourceManifest.Missing => (None, "missing_manifest")
      case SourceManifest.LimitExceeded => (None, "manifest_byte_limit")
      case SourceManifest.Exact(lines) =>
        val files = Try {
          require(lines.headOption.contains("v1"), "unsupported manifest format")
          lines.drop(1).map { line =>
            val row = ujson.read(line)
            val file = uri(row("path").str)
            require(row("action").str == "add" && !row("isDir").bool, "unexpected manifest action")
            require(sameFs(root, file) && pathOf(file).startsWith(pathOf(root) + "/"), "file outside sink")
            file.toASCIIString
          }.distinct.sorted
        }
        files.map(v => (Some(v), "file_sink_commit")).getOrElse((None, "invalid_manifest"))
    }

  def analyze(events: Iterator[String], queryId: String, sink: String,
              manifest: Long => SourceManifest, maxObservations: Int): ujson.Value = {
    require(maxObservations > 0, "observation limit must be positive")
    val expectedQuery = uuid(queryId)
    val root = uri(sink)
    val batches = mutable.HashMap.empty[Long, Batch]

    events.filter(_.trim.nonEmpty).zipWithIndex.foreach { case (line, index) =>
      require(index < maxObservations, "progress observation limit exceeded")
      try {
        val event = ujson.read(line)
        require(uuid(event("id").str) == expectedQuery, "unexpected query ID")
        val run = uuid(event("runId").str)
        val batchId = long(event("batchId"))
        val description = event("sink")("description").str
        require(description.startsWith("FileSink[") && description.endsWith("]"), "unsupported sink")
        val observed = uri(description.substring(9, description.length - 1))
        require(sameFs(root, observed) && pathOf(root) == pathOf(observed), "unexpected sink URI")

        // Spark can reuse the previous batch ID to report an idle trigger.
        if (long(event("numInputRows")) > 0) {
          val offsets = sources(event)
          val sourceCount = event("sources").arr.size
          val batch = batches.get(batchId) match {
            case Some(previous) =>
              previous.copy(runs = previous.runs + run, conflict = previous.conflict || previous.offsets != offsets ||
                previous.sourceCount != sourceCount)
            case None => Batch(Set(run), offsets, sourceCount, conflict = false)
          }
          batches.update(batchId, batch)
        }
      } catch {
        case scala.util.control.NonFatal(error) =>
          val kind = error match {
            case e: IllegalArgumentException if Option(e.getMessage).exists(_.startsWith("requirement failed:")) =>
              e.getMessage
            case _ => "invalid progress event"
          }
          throw new IllegalArgumentException(s"Progress observation ${index + 1}: $kind")
      }
    }

    val ordered = batches.toVector.sortBy(_._1)
    // Only gaps bounded by observed IDs are knowable from a partial capture.
    val gaps = ordered.iterator.map(_._1).sliding(2).collect {
      case Seq(left, right) if right - left > 1 =>
        ujson.Obj("first" -> (left + 1).toString, "last" -> (right - 1).toString)
    }
    val records = ordered.map { case (id, batch) =>
      val (files, evidence) = inspectManifest(root, manifest(id))
      val offsets = if (batch.conflict) Vector.empty else batch.offsets
      val offsetEvidence =
        if (batch.conflict) "conflict"
        else if (offsets.isEmpty || offsets.map(_.source).distinct.size < batch.sourceCount ||
          offsets.exists(o => o.start.isEmpty || o.end.isEmpty)) "partial"
        else "observed"
      ujson.Obj(
        "batchId" -> id.toString,
        "runIds" -> ujson.Arr.from(batch.runs.toVector.sorted.map(ujson.Str(_))),
        "offsetEvidence" -> offsetEvidence,
        "sources" -> ujson.Arr.from(offsets.map(_.json)),
        "fileEvidence" -> (if (files.isDefined) "verified" else "unavailable"),
        "fileEvidenceReason" -> evidence,
        "files" -> ujson.Arr.from(files.getOrElse(Vector.empty).map(ujson.Str(_)))
      )
    }
    ujson.Obj("schemaVersion" -> 1, "queryId" -> expectedQuery, "sink" -> root.toASCIIString,
      "unobservedBatchRanges" -> ujson.Arr.from(gaps), "batches" -> ujson.Arr.from(records))
  }
}
