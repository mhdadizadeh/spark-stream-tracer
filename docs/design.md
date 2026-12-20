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
- Phase one is an offline CLI and deterministic JSON. A live Kafka consumer
  and OpenLineage export can be evaluated after the offline contract is proven.
