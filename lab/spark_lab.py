"""Generate and validate real Spark/Kafka/HDFS captures using synthetic records."""
import argparse
import json
from pathlib import Path
import time

def capture_listener():
    from pyspark.sql.streaming import StreamingQueryListener

    class Capture(StreamingQueryListener):
        def __init__(self):
            self.events = []

        def onQueryStarted(self, event):
            pass

        def onQueryProgress(self, event):
            progress = json.loads(event.progress.json)
            if progress["numInputRows"]:
                self.events.append(progress)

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


def collect(args):
    from pyspark.sql import SparkSession

    workspace = args.workspace.resolve()
    workspace.mkdir(parents=True, exist_ok=True)
    sink = args.hdfs.rstrip("/") + "/synthetic/events"
    checkpoint = args.hdfs.rstrip("/") + "/synthetic/checkpoint"
    spark = (SparkSession.builder.appName("Streaming lineage integration")
             .master("local[2]").config("spark.ui.enabled", "false")
             .config("spark.sql.shuffle.partitions", "2")
             .config("spark.driver.bindAddress", "127.0.0.1")
             .config("spark.driver.host", "127.0.0.1").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    capture = capture_listener()
    spark.streams.addListener(capture)
    try:
        # Start from an empty broker and generate three disjoint sets.
        for group in range(3):
            values = [(f"fixture-{group}-{i}", i % 2) for i in range(12)]
            (spark.createDataFrame(values, "value string, partition int")
             .write.format("kafka").option("kafka.bootstrap.servers", args.kafka)
             .option("topic", args.topic).save())
            query = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", args.kafka)
                     .option("subscribe", args.topic).option("startingOffsets", "earliest").load()
                     .selectExpr("CAST(value AS STRING) AS value", "topic", "partition", "offset")
                     .writeStream.format("parquet").option("path", sink)
                     .option("checkpointLocation", checkpoint).trigger(availableNow=True).start())
            if not query.awaitTermination(90):
                query.stop()
                raise RuntimeError("Spark query timed out")
            for _ in range(40):
                if len(capture.events) >= group + 1:
                    break
                time.sleep(0.25)
            assert len(capture.events) == group + 1, capture.events
        assert len({p["id"] for p in capture.events}) == 1
        assert len({p["runId"] for p in capture.events}) == 3
        assert len({p["batchId"] for p in capture.events}) == 3
        (workspace / "progress.ndjson").write_text(
            "".join(json.dumps(p) + "\n" for p in capture.events), encoding="utf-8")
        copy_hdfs_file(spark, checkpoint + "/metadata", workspace / "checkpoint.json")
        manifests = workspace / "metadata"
        manifests.mkdir(exist_ok=True)
        for event in capture.events:
            batch = str(event["batchId"])
            copy_hdfs_file(spark, sink + "/_spark_metadata/" + batch, manifests / batch)
        (workspace / "sink.txt").write_text(sink + "\n", encoding="utf-8")
        # Ground truth uses payload groups and Spark input_file_name, not commit metadata.
        from pyspark.sql.functions import input_file_name
        rows = (spark.read.parquet(sink).withColumn("file", input_file_name()).collect())
        assert len(rows) == 36 and len({r.value for r in rows}) == 36
        truth = {}
        for r in rows:
            group = r.value.split("-")[1]
            truth.setdefault(group, []).append(r.asDict())
        (workspace / "truth.json").write_text(json.dumps(truth), encoding="utf-8")
    finally:
        spark.stop()


def verify(args):
    root = args.workspace
    truth = json.loads((root / "truth.json").read_text())
    report = json.loads((root / "report.json").read_text())
    batches = report["batches"]
    assert len(batches) == 3
    for i, batch in enumerate(batches):
        expected = truth[str(i)]
        assert batch["fileEvidence"] == "verified", batch
        assert set(batch["files"]) == {row["file"] for row in expected}, batch
        ranges = {(r["topic"], r["partition"]): r for r in batch["sources"]}
        for row in expected:
            item = ranges[(row["topic"], row["partition"])]
            # Spark may omit the start on the first observation. Kafka offset
            # zero is known only to this fixture's independent validator.
            assert int(item["startInclusive"] or 0) <= row["offset"] < int(item["endExclusive"])
    print("Validated 3 logical batches, 3 runs and 36 rows against actual Parquet files.")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=["collect", "verify"])
    parser.add_argument("workspace", type=Path)
    parser.add_argument("--hdfs")
    parser.add_argument("--kafka")
    parser.add_argument("--topic", default="lineage-fixture")
    args = parser.parse_args()
    (collect if args.mode == "collect" else verify)(args)


if __name__ == "__main__":
    main()
