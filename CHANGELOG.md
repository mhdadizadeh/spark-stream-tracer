# Changelog

## 0.1.0

- Analyze Spark Structured Streaming progress and Kafka offset ranges offline.
- Verify committed file sets using per-batch Spark file-sink metadata.
- Report missing and conflicting evidence with stable batch-level JSON.
- Inspect a batch or trace an exact file URI from a saved report.
- Include a synthetic demo, reproducible benchmark and Kafka/Spark/HDFS lab.
- Surface unobserved batch ranges and mark incomplete multi-source offsets.
- Exercise driver recovery and file-sink compaction with an isolated lab.
- Validate exact partition boundaries and benchmark wider capture shapes.
- Add a Kafka-backed live tracer for Spark progress and checkpoint commit logs.
- Store live batch evidence and consumer offsets atomically in SQLite.
- Add a local Spark 3.2.3 foreachBatch recovery and replay experiment.
