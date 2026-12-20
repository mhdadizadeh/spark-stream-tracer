# Spark Stream Tracer

Follow Apache Spark Structured Streaming micro-batches as progress and checkpoint logs arrive through Kafka. Inspect the Kafka topic, partition and offset ranges, and see which attempts committed.

The live tracer accepts Kafka source progress from \`foreachBatch\` jobs. File attribution requires an explicit, trusted commit manifest for the same query, run and batch. Generic write logs and successful checkpoints do not identify the files written by an application callback.

| Mode | Input | Result |
| --- | --- | --- |
| [Live](live/README.md) | Driver logs delivered to Kafka | Durable batch and attempt state, offset ranges and file evidence where available |
| [Offline](docs/offline.md) | Saved progress, checkpoint identity and built-in Parquet file-sink logs | Inspect batches and trace files recorded in retained commit manifests |

## Run the live tracer

Use Linux, Python 3.11 and an existing Kafka topic with Spark driver logs.

~~~sh
python3 -m pip install -r live/requirements.txt
python3 -m live.tracer watch --broker localhost:9092 --topic spark-logs --db tracer.sqlite3
~~~

Read the report in another terminal.

~~~sh
python3 -m live.tracer report --db tracer.sqlite3
~~~

The report shows the current state from SQLite. Kafka positions and their corresponding events are written in one transaction so the tracer can resume after a restart. Unknown boundaries remain null and ambiguous files remain unassigned.
Use the report option `--observed-writes` to inspect file movements with query and run context separately.

See the [event formats, collection requirements and local lab](live/README.md) before connecting an existing pipeline. For historical recovery and analysis using Spark's built-in Parquet sink, see the [offline walkthrough](docs/recovery.md).

[Contributing](CONTRIBUTING.md) · [Changelog](CHANGELOG.md) · [Security](SECURITY.md) · [Apache License 2.0](LICENSE)
