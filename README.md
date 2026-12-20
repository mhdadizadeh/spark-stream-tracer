# Spark Streaming Lineage

Trace a Spark Structured Streaming micro-batch from Kafka offset ranges to the
Parquet files recorded by Spark's built-in file sink. Analyze a captured run
locally with a Scala CLI and inspect the evidence behind each batch.

```text
Spark progress NDJSON ─────┐
Checkpoint query identity ├──► Offline analyzer ──► JSON report by batch
File-sink commit metadata ┘
```

## Quick start

Build with sbt and a JDK, then use Python 3 to generate a synthetic example.

```sh
sbt test assembly
python3 tools/fixture.py /tmp/lineage-example
java -jar target/scala-2.12/spark-streaming-lineage-assembly-0.1.0.jar analyze \
  /tmp/lineage-example/progress.ndjson /tmp/lineage-example/checkpoint.json \
  /tmp/lineage-example/metadata hdfs://example.test/events > /tmp/lineage-report.json
python3 tools/fixture.py /tmp/lineage-example --verify /tmp/lineage-report.json
```

Each report contains a stable query ID and the batches in ascending order.
For every batch the report lists observed run IDs, source indexes and Kafka
topic/partition offset ranges, and committed file paths when available.
Integers that identify batches or offsets are emitted as decimal strings.
Use `inspect REPORT_JSON BATCH_ID` to select a batch, or
`trace REPORT_JSON FILE_URI` to find the batches that list a particular
committed file. Both commands return an empty batch list when no match exists.

## Analyze a captured run

1. Export one query's Spark listener progress objects to NDJSON.
2. Copy the file named `metadata` from that query's checkpoint.
3. Copy the `_spark_metadata` directory from the matching built-in Parquet
   file sink. Use a completed capture and retain the original file names.
4. Pass the original sink URI, as reported by Spark in the progress event.
   The analyzer expects these three inputs to come from the same query and sink.
5. Inspect `offsetEvidence`, `fileEvidence` and `fileEvidenceReason` before using
   the corresponding ranges or files. An optional final argument controls the
   maximum number of progress observations. The default is 10,000. A capture
   can contain up to 64 MiB of progress and 64 MiB of manifests, with a 4 MiB
   limit for any individual manifest.

## Evidence and limits

- A per-batch Spark commit manifest can verify the set of output files. This is
  batch-level lineage. A specific record's destination file is outside the
  contract.
- Cumulative `.compact` logs, missing logs, malformed records and other
  sources/sinks have explicit handling. Only retained per-batch manifests
  support verified associations. An empty verified manifest is valid.
- Kafka ranges are start-inclusive and end-exclusive. A missing boundary
  remains unknown. Observations with conflicting ranges are reported without a
  chosen range. Idle zero-input progress does not create a lineage record.
- Inputs are local exports. The CLI does not need connectivity to Spark,
  Kafka, or HDFS while analyzing a capture.
- The accepted snapshot format is based on Spark 3.5's progress events and
  version 1 file-sink metadata. An unsupported event fails with a diagnostic.
  JSON numeric offsets outside the exact IEEE-754 integer range must be
  exported as decimal strings.

See [the design notes](docs/design.md) for the evidence model and ecosystem.
The original project began as a Kafka consumer for Spark and HDFS logs. The
public history preserves the dates and attribution of its two original
development snapshots while including only source excerpts cleared for
publication. The offline analyzer is the current supported release.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) and [SECURITY.md](SECURITY.md).
Licensed under [Apache License 2.0](LICENSE).
