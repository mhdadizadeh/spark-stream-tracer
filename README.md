# Spark Streaming Lineage

Which Kafka offsets did Spark consume when it wrote a particular Parquet file?
This Scala CLI reconstructs **micro-batch lineage** from a saved Spark
Structured Streaming capture. It runs offline. It reports the input ranges
and the committed files of the batch that wrote the file. It cannot tell
which records went into each individual file.

```mermaid
flowchart LR
  K[Kafka partitions] --> S[Spark Structured Streaming]
  S --> P[Parquet files]
  S --> L[Progress events]
  S --> C[Checkpoint metadata]
  S --> M[File sink commit log]
  subgraph Offline analysis
    L --> A[Match query, sink and batch]
    C --> A
    M --> A
    A --> R[JSON evidence report]
    R --> T[Trace a file]
    R --> I[Inspect a batch]
  end
```

## Try a file investigation

Use sbt, a JDK and Python 3. The example creates synthetic metadata locally.
The first build downloads dependencies.

```sh
sbt test assembly
jar=target/scala-2.12/spark-streaming-lineage-assembly-0.1.0.jar
demo=$(mktemp -d)
python3 tools/fixture.py "$demo"
java -jar "$jar" analyze "$demo/progress.ndjson" "$demo/checkpoint.json" \
  "$demo/metadata" hdfs://example.test/events > "$demo/report.json"
python3 tools/fixture.py "$demo" --verify "$demo/report.json"
java -jar "$jar" trace "$demo/report.json" hdfs://example.test/events/part-000001.parquet
java -jar "$jar" inspect "$demo/report.json" 1
```

Both lookups return batch 1. Its input covers offsets 10 through 19 on
partition 0. Here is an excerpt from the CLI output.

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
  "fileEvidenceReason": "file_sink_commit",
  "files": ["hdfs://example.test/events/part-000001.parquet"]
}
```

For a real Spark example with synthetic records, see the
[recovery walkthrough](docs/recovery.md). Run the [integration lab](lab/README.md)
to reproduce a driver failure and compare the report with physical Parquet files.

## Analyze a captured run

1. Export one query's Spark listener progress objects to NDJSON.
2. Copy the file named `metadata` from that query's checkpoint.
3. Copy the `_spark_metadata` directory from the matching built-in Parquet
   file sink. Use a completed capture and retain the original file names.
4. Supply the original sink URI exactly as reported by Spark. Ensure the three
   inputs belong together. File manifests alone cannot establish query identity.
5. Check `unobservedBatchRanges`, `offsetEvidence`, `fileEvidence` and
   `fileEvidenceReason` before using a result. Batch IDs and offsets are
   decimal strings. The query ID is stable across checkpoint restarts.

## Troubleshooting

| Observation | Interpretation and next step |
| --- | --- |
| An exact file URI returns no batches | Check the sink URI and manifest coverage. A lookup miss cannot establish that the file was never written. |
| A range starts at `null` | Spark omitted the boundary. Keep it unknown until another trusted source establishes it. |
| A range is marked `conflict` | Multiple observations disagree. Check the original progress events for that batch. |
| A file set is marked `compacted_manifest` | The cumulative snapshot cannot prove which files this batch wrote. Look for an archived per-batch manifest. |
| There is a gap between reported batch IDs | Inspect the listener export for missing events and check for zero-input triggers. A gap alone does not establish data loss. |

## Scope

The analyzer expects Spark progress and version 1 file-sink metadata, with
Kafka sources and a built-in file sink. It checks paths in the manifest
without contacting the cluster or checking the continued existence of files.
The capture must fit in memory. Default limits are 10,000 progress observations,
64 MiB each of progress and manifest data, and 4 MiB per manifest. An optional
final argument to `analyze` overrides the observation count. Lookups accept
reports up to 128 MiB. Export offsets above the exact IEEE-754 integer range
as decimal strings.

Read the [evidence model](docs/design.md), [benchmark](docs/benchmark.md)
and [compatibility results](lab/README.md). The project began as a Kafka
consumer for Spark and HDFS logs. The sanitized history preserves the dates
and attribution of two early development snapshots with selected source
excerpts. The offline analyzer is the supported release.

See [CONTRIBUTING.md](CONTRIBUTING.md) and [SECURITY.md](SECURITY.md).
Licensed under [Apache License 2.0](LICENSE).
