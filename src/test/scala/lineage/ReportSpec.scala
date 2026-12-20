package lineage

import org.scalatest.funsuite.AnyFunSuite

class ReportSpec extends AnyFunSuite {
  private val query = "00000000-0000-0000-0000-000000000001"
  private val run1 = "00000000-0000-0000-0000-000000000002"
  private val run2 = "00000000-0000-0000-0000-000000000003"
  private val sink = "hdfs://example.test/output"
  private val path = sink + "/part-1.parquet"

  private def progress(run: String = run1, batch: Long = 1, start: Long = 10,
                       end: Long = 14): String = {
    val source = ujson.Obj(
      "description" -> "KafkaV2[Subscribe[events]]",
      "startOffset" -> ujson.Obj("events" -> ujson.Obj("0" -> start)),
      "endOffset" -> ujson.Obj("events" -> ujson.Obj("0" -> end))
    )
    ujson.write(ujson.Obj("id" -> query, "runId" -> run, "batchId" -> batch,
      "numInputRows" -> 4, "sink" -> ujson.Obj("description" -> s"FileSink[$sink]"),
      "sources" -> ujson.Arr(source)))
  }

  private def commit(file: String): SourceManifest =
    SourceManifest.Exact(Vector("v1", ujson.write(
      ujson.Obj("path" -> file, "isDir" -> false, "action" -> "add"))))

  private def report(rows: String*)(manifest: Long => SourceManifest): ujson.Value =
    Report.analyze(rows.iterator, query, sink, manifest, 100)

  test("identifies a logical batch independently of run and verifies files with a commit record") {
    val result = report(progress(run2), progress(), progress())(_ => commit(path))
    val batch = result("batches")(0)
    assert(batch("runIds").arr.toVector == Vector(ujson.Str(run1), ujson.Str(run2)))
    assert(batch("fileEvidence").str == "verified")
    assert(batch("files").arr.toVector == Vector(ujson.Str(path)))
    assert(batch("sources")(0)("startInclusive").str == "10")
    assert(batch("sources")(0)("endExclusive").str == "14")
    assert(result("batches").arr.size == 1)
  }

  test("never assigns the files of an adjacent batch or a compacted manifest") {
    val result = report(progress(batch = 2), progress()) {
      case 1 => SourceManifest.Compacted
      case _ => commit(path)
    }
    assert(result("batches")(0)("fileEvidence").str == "unavailable")
    assert(result("batches")(0)("files").arr.isEmpty)
    assert(result("batches")(1)("files")(0).str == path)
  }

  test("reports divergent offset observations as conflicting") {
    val result = report(progress(), progress(run2, end = 15))(_ => commit(path))
    assert(result("batches")(0)("offsetEvidence").str == "conflict")
    assert(result("batches")(0)("sources").arr.isEmpty)
  }

  test("rejects mismatched query identity and mismatched sink") {
    intercept[IllegalArgumentException] {
      report(progress().replace(query, run2))(_ => commit(path))
    }
    intercept[IllegalArgumentException] {
      report(progress().replace(sink, sink + "-wrong"))(_ => commit(path))
    }
  }

  test("rejects unsupported manifest versions and files outside the sink") {
    val unsupported = report(progress())(_ => SourceManifest.Exact(Vector("v2")))
    assert(unsupported("batches")(0)("fileEvidence").str == "unavailable")
    val foreign = report(progress())(_ => commit(sink + "2/part.parquet"))
    assert(foreign("batches")(0)("fileEvidence").str == "unavailable")
  }

  test("tracks absent initial offsets and retains a verified empty commit") {
    val event = ujson.read(progress())
    event("sources")(0)("startOffset") = ujson.Null
    val batch = report(ujson.write(event))(_ => SourceManifest.Exact(Vector("v1")))("batches")(0)
    assert(batch("offsetEvidence").str == "partial")
    assert(batch("sources")(0)("startInclusive") == ujson.Null)
    assert(batch("fileEvidence").str == "verified")
    assert(batch("files").arr.isEmpty)
  }

  test("limits how many observations are kept") {
    intercept[IllegalArgumentException] {
      Report.analyze(Iterator(progress(), progress()), query, sink, _ => commit(path), 1)
    }
  }

  test("keeps all source and partition identities and handles Spark's JSON strings") {
    val event = ujson.read(progress())
    event("sources")(0)("endOffset") = ujson.Str("{\"events\":{\"0\":14,\"2\":7}}")
    event("sources").arr += ujson.Obj("description" -> "KafkaV2[Subscribe[events]]",
      "startOffset" -> "{}", "endOffset" -> "{\"events\":{\"0\":3}}")
    val ranges = report(ujson.write(event))(_ => commit(path))("batches")(0)("sources").arr
    assert(ranges.map(_("sourceIndex").num).toVector == Vector(0.0, 0.0, 1.0))
    assert(ranges.map(_("partition").num).toVector == Vector(0.0, 2.0, 0.0))
    assert(ranges(1)("startInclusive") == ujson.Null)
  }

  test("reports unobserved batch ranges without fabricating records or assuming a zero start") {
    val result = report(progress(batch = 8), progress(batch = 3), progress(batch = 4))(_ => commit(path))
    assert(result("batches").arr.map(_("batchId").str).toVector == Vector("3", "4", "8"))
    assert(result("unobservedBatchRanges") == ujson.Arr(
      ujson.Obj("first" -> "5", "last" -> "7")))
  }

  test("does not claim complete offsets for a Kafka source with no boundaries") {
    val event = ujson.read(progress())
    event("sources").arr += ujson.Obj("description" -> "KafkaV2[Subscribe[other]]",
      "startOffset" -> ujson.Null, "endOffset" -> ujson.Null)
    val batch = report(ujson.write(event))(_ => commit(path))("batches")(0)
    assert(batch("offsetEvidence").str == "partial")
  }

  test("distinguishes missing and damaged manifests from an empty commit") {
    val result = report(progress(), progress(batch = 2), progress(batch = 3)) {
      case 1 => SourceManifest.Missing
      case 2 => SourceManifest.Exact(Vector("v1", "{"))
      case _ => SourceManifest.Exact(Vector("v1"))
    }
    assert(result("batches").arr.map(_("fileEvidenceReason").str).toVector ==
      Vector("missing_manifest", "invalid_manifest", "file_sink_commit"))
  }

  test("preserves exact decimal strings and refuses an unsafe numeric offset") {
    val event = ujson.read(progress())
    event("sources")(0)("endOffset")("events")("0") = "9007199254740993"
    val batch = report(ujson.write(event))(_ => commit(path))("batches")(0)
    assert(batch("sources")(0)("endExclusive").str == "9007199254740993")
    event("sources")(0)("endOffset")("events")("0") = ujson.Num(9007199254740992d)
    intercept[IllegalArgumentException](report(ujson.write(event))(_ => commit(path)))
  }
}
