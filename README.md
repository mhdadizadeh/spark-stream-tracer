# Spark Stream Tracer

Follow Apache Spark Structured Streaming micro-batches as progress and checkpoint logs arrive through Kafka. Inspect Kafka topic, partition and offset ranges, and see which attempts committed.

The live tracer accepts Kafka source progress from `foreachBatch` jobs. File attribution requires an explicit, trusted commit manifest for the same query, run and batch. Generic write logs and successful checkpoints cannot identify which files an application callback wrote.

| Mode | Input | Result |
| --- | --- | --- |
| [Live](live/README.md) | Driver logs delivered to Kafka | Durable batch and attempt state, offset ranges and file evidence where available |
| [Offline](docs/offline.md) | Saved progress, checkpoint identity and built-in Parquet file-sink logs | Inspect batches and trace files recorded in retained commit manifests |

## Try the live tracer

**Starting from scratch?** Run the [self-contained Kafka and Spark lab](live/README.md#reproduce-the-local-integration). It starts a disposable broker and uses synthetic records. The lab was verified on Spark 3.2.3 with local ORC output. It forwards native Spark progress and supplies a checkpoint message after reading the real commit marker. Production log collection and live HDFS output remain outside this validation.

**Have a Kafka topic with Spark driver logs?** From the repository root on Linux with Python 3.11, set up a virtual environment and start the watcher. Replace the broker and topic with your own.

~~~sh
python3.11 -m venv "$HOME/.local/share/spark-stream-tracer-venv"
. "$HOME/.local/share/spark-stream-tracer-venv/bin/activate"
python -m pip install -r live/requirements.txt

trace_dir="$HOME/.local/state/spark-stream-tracer"
mkdir -p "$trace_dir"
python -m live.tracer watch --broker localhost:9092 --topic spark-logs --db "$trace_dir/trace.sqlite3"
~~~

The watcher prints a ready message when it starts reading Kafka. From the repository root in another terminal, read the current snapshot.

~~~sh
. "$HOME/.local/share/spark-stream-tracer-venv/bin/activate"
python -m live.tracer report --db "$HOME/.local/state/spark-stream-tracer/trace.sqlite3"
~~~

The local lab produces one batch in each of these states.

| Batch status | File evidence | Meaning |
| --- | --- | --- |
| `committed` | Unavailable | Spark recorded the batch commit in its checkpoint. |
| `verified` | Two ORC files | Progress, checkpoint commit and a trusted file manifest agree for the same attempt. |

See the [event formats and collector setup](live/README.md) to connect an existing pipeline. For historical recovery with Spark's built-in Parquet sink, see the [offline walkthrough](docs/recovery.md).

[Contributing](CONTRIBUTING.md) · [Changelog](CHANGELOG.md) · [Security](SECURITY.md) · [Apache License 2.0](LICENSE)
