# Scope and correctness

This offline tool correlates Apache Spark Structured Streaming progress with
Spark's built-in Parquet file sink. Its unit of reporting is a logical batch.
A report identifies Kafka offset ranges and the set of files committed by a
batch. It makes no claim about which individual file contains a given record.

OpenLineage's Spark integration emits events for dataset lineage. This CLI
addresses offline investigation of Kafka offset ranges and committed file sets
with explicit evidence and gaps. See https://openlineage.io/docs/guides/spark/.

## Evidence

- Associate the progress export with one checkpoint identity and one file sink.
  Require the checkpoint query ID and the Spark progress FileSink path to match.
- Store query ID, batch ID and run IDs separately. Repeated observations of the
  same logical batch are acceptable if their input ranges agree.
- Only a valid, uncompacted per-batch Spark file-sink record provides a file
  set. Run-only log messages cannot identify a batch reliably.
- A compacted manifest is a cumulative snapshot. Never use it to reconstruct
  a single batch's file set. Emit an explicit diagnostic for unavailable
  evidence. Process complete snapshots, not directories still being copied.
- Source offsets are a range with an inclusive start and exclusive end. An
  absent start is unknown. A verified file set can coexist with unknown
  offsets. Report those uncertainties separately.
- The CLI produces deterministic JSON offline. A live Kafka consumer
  and OpenLineage export are outside the current scope.

## Reading gaps

The report sorts nonempty micro-batches by ID. The top-level
`unobservedBatchRanges` array contains inclusive decimal-string bounds
for holes between those observations. For example, seeing 3, 4 and 8
yields one range from 5 through 7. The analyzer never expands the gap
into synthetic batches or infers missing batches outside the export.
A partial export, dropped progress events and filtered zero-input triggers
can all create gaps. The report makes no statement about lost records.

A Kafka range is half-open. A missing start or end remains unknown.
If one source exposes no partitions, the batch has partial offset evidence
even if another source reports complete ranges. Conflicting observations
suppress the batch's ranges. This leaves file evidence independent of
offset evidence. A valid header-only commit can verify an empty file set.
A malformed manifest cannot.

The lab validates exact offset bounds by reading both partitions back from
Parquet. Its bounded, synthetic input has a known contiguous offset sequence
with one row per offset and no filters. Production Kafka logs may have
offset gaps. The core analyzer does not impose that test-only assumption.

## Input limits

The analyzer holds the report in memory. By default it processes up to
10,000 progress observations. An optional final argument to `analyze`
sets the observation limit. It does not change the byte limits.

| Input | Limit |
| --- | ---: |
| Progress export | 64 MiB |
| Checkpoint metadata | 8 KiB |
| Individual manifest | 4 MiB |
| Total manifest data read | 64 MiB |
| Report for `trace` or `inspect` | 128 MiB |

A manifest over the individual or remaining byte budget produces
`manifest_byte_limit` for that batch. The analyzer can still report
its Kafka ranges. Batch IDs and offsets appear as decimal strings in the
report. Export integers above the exact IEEE-754 range as decimal strings
to avoid precision loss.

## Project history

The original 2025 prototype consumed log messages from Kafka and correlated
Spark progress with HDFS writes. A run can span many batches, so a run ID
alone cannot establish which batch committed a file. The current analyzer
uses the checkpoint query ID, batch ID and retained file-sink commits.
The first two commits in this distribution contain selected, sanitized
excerpts from the prototype with their original dates and attribution.
