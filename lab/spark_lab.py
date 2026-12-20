"""Isolated synthetic Kafka -> Spark -> HDFS experiment and independent verifier."""
import argparse
from collections import defaultdict
import json
from pathlib import Path
import time


def listener(root, spark, crash):
    from pyspark.sql.streaming import StreamingQueryListener

    class Capture(StreamingQueryListener):
        def onQueryStarted(self, event):
            pass

        def onQueryProgress(self, event):
            progress = json.loads(event.progress.json)
            if not progress["numInputRows"]:
                return
            with (root / "progress.ndjson").open("a", encoding="utf-8") as log:
                log.write(json.dumps(progress) + "\n")
            if crash and progress["batchId"] == 4:
                # The runner starts this disposable local JVM solely for this test.
                (root / "halt-requested").touch()
                spark._jvm.java.lang.Runtime.getRuntime().halt(73)

        def onQueryTerminated(self, event):
            pass

        def onQueryIdle(self, event):
            pass

    return Capture()


def copy_hdfs_file(spark, uri, dest):
    jvm = spark._jvm
    path = jvm.org.apache.hadoop.fs.Path(uri)
    fs = path.getFileSystem(spark._jsc.hadoopConfiguration())
    fs.copyToLocalFile(False, path, jvm.org.apache.hadoop.fs.Path(dest.as_uri()), True)


def export(spark, root, sink, checkpoint, count):
    # Read the physical files independently of the commit logs being tested.
    from pyspark.sql.functions import input_file_name
    rows = spark.read.parquet(sink + "/*.parquet").withColumn("file", input_file_name()).collect()
    assert len(rows) == count * 2
    assert {r.value for r in rows} == {f"fixture-{i}" for i in range(count * 2)}
    assert {(r.partition, r.offset) for r in rows} == {(p, i) for p in (0, 1) for i in range(count)}
    truth = defaultdict(list)
    for row in rows:
        # maxOffsetsPerTrigger=2 and two equally populated partitions.
        truth[str(row.offset)].append(row.asDict())
    (root / "truth.json").write_text(json.dumps(truth), encoding="utf-8")
    (root / "sink.txt").write_text(sink, encoding="utf-8")
    copy_hdfs_file(spark, checkpoint + "/metadata", root / "checkpoint.json")
    metadata = root / "metadata"
    metadata.mkdir()
    jvm = spark._jvm
    path = jvm.org.apache.hadoop.fs.Path(sink + "/_spark_metadata")
    fs = path.getFileSystem(spark._jsc.hadoopConfiguration())
    for status in fs.listStatus(path):
        name = status.getPath().getName()
        if name.split(".")[0].isdigit():
            copy_hdfs_file(spark, status.getPath().toString(), metadata / name)


def collect(args):
    from pyspark.sql import SparkSession

    root = args.workspace.resolve()
    sink = args.hdfs + "/synthetic/events"
    checkpoint = args.hdfs + "/synthetic/checkpoint"
    crash = args.mode == "crash"
    spark = (SparkSession.builder.appName("Lineage recovery lab")
             .master("local[2]").config("spark.ui.enabled", "false")
             .config("spark.sql.shuffle.partitions", "2")
             .config("spark.sql.streaming.fileSink.log.deletion", "false")
             .config("spark.sql.streaming.fileSink.log.compactInterval", "10")
             .config("spark.driver.bindAddress", "127.0.0.1")
             .config("spark.driver.host", "127.0.0.1").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    capture = listener(root, spark, crash)
    spark.streams.addListener(capture)
    try:
        if crash:
            values = [(f"fixture-{i}", i % 2) for i in range(args.batches * 2)]
            (spark.createDataFrame(values, "value string, partition int")
             .write.format("kafka").option("kafka.bootstrap.servers", args.kafka)
             .option("topic", args.topic).save())
        stream = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", args.kafka)
                  .option("subscribe", args.topic).option("startingOffsets", "earliest")
                  .option("maxOffsetsPerTrigger", 2).load()
                  .selectExpr("CAST(value AS STRING) AS value", "topic", "partition", "offset")
                  .writeStream.format("parquet").option("path", sink)
                  .option("checkpointLocation", checkpoint))
        # Space out triggers before the fault so the listener can persist batch 4.
        query = (stream.trigger(processingTime="3 seconds") if crash
                 else stream.trigger(availableNow=True)).start()
        if not query.awaitTermination(120 if crash else max(300, 6 * args.batches)):
            query.stop()
            raise RuntimeError("Spark query timed out")
        for _ in range(40):
            lines = (root / "progress.ndjson").read_text().splitlines()
            if len(lines) >= args.batches:
                break
            time.sleep(0.25)
        events = [json.loads(line) for line in lines]
        assert [p["batchId"] for p in events] == list(range(args.batches))
        assert len({p["id"] for p in events}) == 1
        assert len({p["runId"] for p in events}) == 2
        assert all(p["numInputRows"] == 2 for p in events)
        export(spark, root, sink, checkpoint, args.batches)
    finally:
        spark.stop()


def verify(args):
    root = args.workspace
    truth = json.loads((root / "truth.json").read_text())
    report = json.loads((root / "report.json").read_text())
    batches = report["batches"]
    events = [json.loads(line) for line in (root / "progress.ndjson").read_text().splitlines()]
    assert len(batches) == len(truth) == len(events) > 0
    assert not report.get("unobservedBatchRanges")
    compacted = 0
    for i, batch in enumerate(batches):
        assert batch["batchId"] == str(i) == str(events[i]["batchId"]), batch
        assert report["queryId"] == events[i]["id"]
        assert batch["runIds"] == [events[i]["runId"]], batch
        expected = truth[str(i)]
        if (root / "metadata" / f"{i}.compact").exists():
            assert batch["fileEvidence"] == "unavailable" and not batch["files"], batch
            assert batch["fileEvidenceReason"] == "compacted_manifest", batch
            compacted += 1
        else:
            assert batch["fileEvidence"] == "verified", batch
            assert batch["files"] == sorted({row["file"] for row in expected}), batch
        offsets = defaultdict(list)
        for row in expected:
            offsets[(row["topic"], row["partition"])].append(row["offset"])
        assert len(batch["sources"]) == len(offsets), batch
        for item in batch["sources"]:
            key = (item["topic"], item["partition"])
            assert key in offsets and item["sourceIndex"] == 0, batch
            values = sorted(offsets.pop(key))
            assert values == list(range(values[0], values[-1] + 1))
            assert item["endExclusive"] == str(values[-1] + 1), batch
            if i or item["startInclusive"] is not None:
                assert item["startInclusive"] == str(values[0]), batch
        partial = any(x["startInclusive"] is None for x in batch["sources"])
        assert batch["offsetEvidence"] == ("partial" if partial else "observed"), batch
    if len(batches) >= 10:
        assert compacted == len(batches) // 10, "expected compaction every ten batches"
    print(f"Verified {len(batches)} batches, {sum(map(len, truth.values()))} rows, "
          f"{len(batches)-compacted} exact file sets and {compacted} compacted manifests.")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=["crash", "recover", "verify"])
    parser.add_argument("workspace", type=Path)
    parser.add_argument("--hdfs")
    parser.add_argument("--kafka")
    parser.add_argument("--batches", type=int, default=200)
    parser.add_argument("--topic", default="lineage-fixture")
    args = parser.parse_args()
    if not __debug__:
        parser.error("verification needs Python assertions enabled")
    if args.mode == "verify":
        verify(args)
    else:
        collect(args)


if __name__ == "__main__":
    main()
