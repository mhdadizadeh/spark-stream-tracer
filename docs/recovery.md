# Investigate a file after a driver restart

The [recovery lab](../lab/README.md) captured 200 micro-batches on Spark
3.5.8, using two Kafka partitions and a built-in Parquet sink on HDFS.
The first driver halted after committing batch 4. A new driver processed
batches 5 through 199 from the same checkpoint. The query ID stayed stable
while the run ID changed.

## Start with a file

Set `capture` to the results directory printed by `lab/run.sh`. The
following command selects a physical file from the independent Parquet
readback, then asks the CLI to locate its originating batch.

```sh
jar=target/scala-2.12/spark-streaming-lineage-assembly-0.1.0.jar
file=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["5"][0]["file"])' "$capture/truth.json")
java -jar "$jar" trace "$capture/report.json" "$file"
java -jar "$jar" inspect "$capture/report.json" 5
```

The two lookups identified batch 5. This excerpt from the recorded
result omits paths and run IDs.

```json
{
  "batchId": "5",
  "offsetEvidence": "observed",
  "sources": [
    {"sourceIndex": 0, "topic": "lineage-fixture", "partition": 0, "startInclusive": "5", "endExclusive": "6"},
    {"sourceIndex": 0, "topic": "lineage-fixture", "partition": 1, "startInclusive": "5", "endExclusive": "6"}
  ],
  "fileEvidence": "verified",
  "fileEvidenceReason": "file_sink_commit"
}
```

Each partition contributed offset 5. The report lists both files committed
by the batch. To identify a single record's destination within those files,
read the row payloads or use a separate record-level index.

## Investigate a missing association

Repeat the lookup using `"9"` in the Python expression. The file exists in
the Parquet readback, yet `trace` returns an empty list. Inspecting batch 9
explains why.

```sh
java -jar "$jar" inspect "$capture/report.json" 9
```

The recorded result included the following fields.

```json
{
  "batchId": "9",
  "offsetEvidence": "observed",
  "fileEvidence": "unavailable",
  "fileEvidenceReason": "compacted_manifest",
  "files": []
}
```

Spark produced `9.compact`, a cumulative snapshot. Assigning every file
in that snapshot to batch 9 would misattribute earlier writes. The analyzer
keeps the Kafka ranges and withholds the file association. A reader who
needs that association must obtain additional evidence.

## What was observed

| Batch | Run | Partition 0 | Partition 1 | Attributed files |
| --- | --- | --- | --- | ---: |
| 0 | First | [unknown, 1) | [unknown, 1) | 2 |
| 4 | First | [4, 5) | [4, 5) | 2 |
| 5 | Second | [5, 6) | [5, 6) | 2 |
| 9 | Second | [9, 10) | [9, 10) | 0 |

All 400 records were present in 400 physical files. The analyzer could
associate 360 files with 180 batches. The other 20 batches were compaction
points. The two missing start boundaries on batch 0 remained unknown.
This coverage depends on the configured compaction interval and retention.
