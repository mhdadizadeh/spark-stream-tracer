package lineage

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths}

object Main {
  private val Usage = Vector(
    "spark-streaming-lineage analyze PROGRESS_NDJSON CHECKPOINT_METADATA SINK_METADATA_DIR SINK_URI [MAX_OBSERVATIONS]",
    "spark-streaming-lineage inspect REPORT_JSON BATCH_ID",
    "spark-streaming-lineage trace REPORT_JSON FILE_URI"
  ).mkString("Usage:\n  ", "\n  ", "")
  private val MaxReportBytes = 128L * 1024 * 1024
  private val MaxProgressBytes = 64L * 1024 * 1024
  private val MaxManifestBytes = 4L * 1024 * 1024
  private val MaxSnapshotManifestBytes = 64L * 1024 * 1024

  def main(args: Array[String]): Unit = {
    if (args.toVector == Vector("--help")) println(Usage)
    else {
      try println(ujson.write(run(args), indent = 2))
      catch {
        case scala.util.control.NonFatal(error) =>
          System.err.println(Option(error.getMessage).getOrElse(error.getClass.getSimpleName))
          sys.exit(1)
      }
    }
  }

  def run(args: Array[String]): ujson.Value = args.toVector match {
    case Vector("inspect", report, id) => lookup(report, _.obj("batchId").str == id)
    case Vector("trace", report, uri) => lookup(report, _.obj("files").arr.exists(_.str == uri))
    case command if command.headOption.contains("analyze") && (command.size == 5 || command.size == 6) =>
      analyze(args)
    case _ => throw new IllegalArgumentException(Usage)
  }

  private def lookup(reportPath: String, matches: ujson.Value => Boolean): ujson.Value = {
    val input = Paths.get(reportPath)
    require(Files.size(input) <= MaxReportBytes, "report exceeds the lookup byte limit")
    val report = ujson.read(new String(Files.readAllBytes(input), UTF_8))
    require(report("schemaVersion").num == 1, "unsupported report schema")
    ujson.Obj("queryId" -> report("queryId"), "sink" -> report("sink"),
      "batches" -> ujson.Arr.from(report("batches").arr.filter(matches)))
  }

  private def analyze(args: Array[String]): ujson.Value = {
    val checkpoint = Paths.get(args(2))
    require(Files.size(checkpoint) <= 8192, "unexpected checkpoint metadata size")
    val queryId = ujson.read(new String(Files.readAllBytes(checkpoint), UTF_8))("id").str
    val metadata = Paths.get(args(3))
    require(Files.isDirectory(metadata), "sink metadata directory does not exist")
    val capture = Paths.get(args(1))
    require(Files.size(capture) <= MaxProgressBytes, "progress capture exceeds the byte limit")
    val progress = Files.newBufferedReader(capture, UTF_8)
    val manifests = new ManifestReader(metadata)
    try {
      val lines = Iterator.continually(progress.readLine()).takeWhile(_ != null)
      Report.analyze(lines, queryId, args(4), manifests.read,
        if (args.length == 6) args(5).toInt else 10000)
    } finally progress.close()
  }

  private class ManifestReader(metadata: Path) {
    private var bytesRead = 0L

    def read(batchId: Long): SourceManifest = {
      import scala.collection.JavaConverters._
      val path = metadata.resolve(batchId.toString)
      val compacted = metadata.resolve(batchId.toString + ".compact")
      if (Files.exists(compacted)) SourceManifest.Compacted
      else if (!Files.exists(path)) SourceManifest.Missing
      else {
        val size = Files.size(path)
        if (size > MaxManifestBytes || size > MaxSnapshotManifestBytes - bytesRead)
          SourceManifest.LimitExceeded
        else {
          bytesRead += size
          SourceManifest.Exact(Files.readAllLines(path, UTF_8).asScala.toVector)
        }
      }
    }
  }
}
