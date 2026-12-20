package lineage

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files
import org.scalatest.funsuite.AnyFunSuite

class LookupSpec extends AnyFunSuite {
  test("finds reports by batch ID or exact committed file URI") {
    val path = Files.createTempFile("lineage-lookup-", ".json")
    val fileUri = "hdfs://example.test/output/part-0.parquet"
    val batch = ujson.Obj("batchId" -> "1", "files" -> ujson.Arr(fileUri))
    val report = ujson.Obj("schemaVersion" -> 1, "queryId" -> "query",
      "sink" -> "hdfs://example.test/output", "batches" -> ujson.Arr(batch))
    try {
      Files.write(path, ujson.write(report).getBytes(UTF_8))
      assert(Main.run(Array("inspect", path.toString, "1"))("batches")(0) == batch)
      assert(Main.run(Array("trace", path.toString, fileUri))("batches")(0) == batch)
      assert(Main.run(Array("trace", path.toString, "part-0.parquet"))("batches").arr.isEmpty)
    } finally Files.deleteIfExists(path)
  }
}
