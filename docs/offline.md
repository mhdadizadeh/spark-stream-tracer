# Spark Stream Tracer

Trace a Parquet file back to the **Spark Structured Streaming micro-batch** that wrote it and inspect the Kafka offsets that batch consumed. This Scala CLI works offline from saved Spark metadata.

`Scala 2.12` · [Tested on Spark 3.4.4 and 3.5.8](../lab/README.md#compatibility-results) · [Apache 2.0](../LICENSE)

[Quick start](#quick-start) · [Recovery walkthrough](./recovery.md) · [Validation](#validation) · [Capture requirements](#capture-requirements)

## Why this tool?

After a driver restart, two Spark runs can share a checkpoint. If a downstream job flags a Parquet file, which run committed it? Which Kafka partitions and offset ranges should you investigate?

A dataset lineage graph can show that a Kafka topic feeds a table. This tool complements systems such as OpenLineage by reconstructing individual batches from saved progress events and file commits. You can trace a file, inspect a batch, and see where evidence is missing or contradictory.

**Before you start**, save the query's progress events and retain its per-batch commit logs. A checkpoint alone cannot reconstruct the file history. The report links inputs and outputs at batch granularity. It cannot identify which file contains a particular record.

## How it works

![Spark progress, checkpoint identity and file-sink commits feed an offline analyzer that reports Kafka ranges and committed files for each batch.](./lineage.svg)

The analyzer checks the query ID and sink URI, groups observations by batch ID and keeps the run IDs. It evaluates Kafka ranges and file commits independently.

### Example investigation

In the [recovery lab](./recovery.md), the first driver stopped after batch 4. A new driver resumed from the same checkpoint.

| Batch | Run | Kafka offsets on each of two partitions | File evidence |
| ---: | --- | --- | --- |
| 4 | First | `[4, 5)` | Two committed files |
| 5 | Second | `[5, 6)` | Two committed files |
| 9 | Second | `[9, 10)` | Cumulative manifest only |

For batch 9, Spark wrote `9.compact`. The report keeps the Kafka ranges and leaves the file list empty. Assigning the whole snapshot to batch 9 would misattribute earlier writes.

## Quick start

From the repository root, use a JDK, sbt and Python 3 to generate a local example. The first build downloads dependencies. The example runs without a Spark cluster, Kafka broker or HDFS.

```sh
sbt test assembly
jar=target/scala-2.12/spark-stream-tracer-assembly-0.1.0.jar
demo=$(mktemp -d)
python3 tools/fixture.py "$demo"

java -jar "$jar" analyze "$demo/progress.ndjson" "$demo/checkpoint.json" \
  "$demo/metadata" hdfs://example.test/events > "$demo/report.json"

python3 tools/fixture.py "$demo" --verify "$demo/report.json"
java -jar "$jar" trace "$demo/report.json" \
  hdfs://example.test/events/part-000001.parquet
java -jar "$jar" inspect "$demo/report.json" 1
```

Both lookups return batch 1. This excerpt shows offsets 10 through 19 on partition 0. The end boundary is exclusive.

```json
{
  "batchId": "1",
  "offsetEvidence": "observed",
  "sources": [
    {
      "sourceIndex": 0,
      "topic": "events",
      "partition": 0,
      "startInclusive": "10",
      "endExclusive": "20"
    }
  ],
  "fileEvidence": "verified",
  "files": ["hdfs://example.test/events/part-000001.parquet"]
}
```

## Validation

We halted a local Spark driver after its fifth commit and restarted it from the same checkpoint. We read the synthetic records directly from Parquet to check the file names and offset boundaries independently of the commit logs.

| Spark | Batches before / after restart | Rows read back | Batches with verified files | Compacted batches |
| --- | ---: | ---: | ---: | ---: |
| 3.4.4 | 5 / 195 | 400 | 180 | 20 |
| 3.5.8 | 5 / 195 | 400 | 180 | 20 |

In each run, all 400 end offsets and 398 available start offsets matched the readback. The first two starts remained unknown. Replay tests covered reordered, duplicate, missing, malformed and conflicting evidence.

The lab retained commit logs and compacted every ten batches. Coverage depends on retention and compaction. The failure occurred **after a commit**. Interrupted writes and broker failures remain untested.

[Reproduce the lab](../lab/README.md) · [Review the offline benchmark](./benchmark.md)

## Capture requirements

Use one completed capture from a Kafka query writing Parquet through Spark's built-in file sink. Collect the following inputs from the same query and sink.

| Input | What to save |
| --- | --- |
| Progress | One listener progress object per line in NDJSON. See the [lab listener](../lab/spark_lab.py). |
| Checkpoint | The file named `metadata` in the checkpoint directory. |
| File commits | A copy of `_spark_metadata` with the original file names. Deleted per-batch logs can leave gaps. |
| Sink URI | The original URI from the progress event's `FileSink[…]` description. |

The analyzer reads local exports and version 1 file-sink manifests. A verified file list describes a commit. The analyzer does not check whether those files still exist. Treat captures and reports as [sensitive data](../SECURITY.md).

### Reading incomplete results

| Observation | What to check |
| --- | --- |
| Empty `trace` result | Check the exact file URI and retained manifests. A lookup miss alone cannot establish that the file was never written. |
| `partial` or a `null` boundary | Inspect the original progress event. Keep unknown offsets distinct from zero. |
| `conflict` | Compare observations for the same batch. The report withholds conflicting ranges. |
| `compacted_manifest` | Look for an archived per-batch manifest. The cumulative snapshot covers multiple batches. |
| `unobservedBatchRanges` | Check for missing progress events or zero-input triggers before concluding that data was lost. |

See the [evidence model and input limits](./design.md) for details.

## Project notes

The project began in 2025 as an experiment correlating Spark and HDFS logs. The current CLI analyzes saved captures. See the [project history](./design.md#project-history) for how the approach changed.

[Contributing](../CONTRIBUTING.md) · [Changelog](../CHANGELOG.md) · [Security](../SECURITY.md) · [Apache License 2.0](../LICENSE)
