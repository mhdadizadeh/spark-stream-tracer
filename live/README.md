# Live Kafka tracing

Send each Spark progress event as a single Kafka record, including the complete JSON when the driver prints it over multiple lines. The tracer accepts a raw `StreamingQueryProgress` JSON object or a log record containing `--STREAMING-QUERY-PROGRESS--` followed by that object. The three IDs come from `id`, `runId` and `batchId`. Keep Kafka offsets distinct from the offsets of the log records themselves.

To record a batch commit, forward the driver's checkpoint rename line with both query and run IDs on the same line. Example with synthetic identifiers:

~~~text
INFO [id = 10000000-0000-0000-0000-000000000001, runId = 10000000-0000-0000-0000-000000000002] Renamed temp file /checkpoints/example/commits/.7.tmp to /checkpoints/example/commits/7
~~~

Configure the existing log collector to retain these messages. A `Write Job committed` message describes one write operation and does not establish that the surrounding `foreachBatch` callback succeeded. A checkpoint line without query and run context cannot be correlated reliably by this adapter.

Read raw file movements with explicit query and run context using the report option `--observed-writes`. These entries are scoped to a run and do not assign files to individual batches.

Failure lines with a batch number and both IDs on the same line are also accepted. A collector may forward an explicit `commit` or `failure` JSON record with `queryId`, `runId` and `batchId`. Publish a complete list of final file URIs with `type: "manifest"` and the same IDs only when a trusted producer can establish the file set for that attempt. Set `--manifest-topic` to an access-controlled Kafka topic for that producer. The tracer verifies consistency of the evidence it receives. It does not independently validate the source of a manifest or check physical file existence. Omit the option for pipelines that cannot generate this evidence.

| Status | Meaning |
| --- | --- |
| `observed` | Query progress was received. |
| `committed` | A batch checkpoint commit was received. File attribution may still be unavailable. |
| `verified` | Matching progress, checkpoint commit and trusted file manifest were received for one attempt. |
| `failed` | All observed attempts are reported failed. |
| `conflict` | Commit, manifest or offset evidence disagrees. |
| `pending` | Only partial evidence arrived. |

The database records the Kafka cluster ID and the topic sets for logs and trusted manifests. Use a separate database for another cluster, topic set or manifest policy. Earlier preview databases without a source identity are still readable. Start the watcher with a new database to replay retained records. Create a new database after deleting and recreating a topic even when its name is unchanged. The consumer assigns the partitions present at startup. Restart it after changing the topic partition count. A new database starts from the earliest retained records. A saved position outside the retained range stops the watcher. Store the database outside the checkout and protect it and any client configuration as sensitive data. The report opens an existing database read-only and reports a missing database as an error. Use `--client-config` for Kafka TLS or SASL connection options. The preview stores evidence indefinitely and the report command reads the full snapshot. Plan retention and resource limits separately before using it as a long-running service.

## Reproduce the local integration

Use JDK 8, Python 3.11, Kafka 3.9.1 binaries, and PySpark 3.2.3. The runner starts its own loopback broker and uses synthetic records. It deliberately fails one disposable Spark query after an ORC write and restarts the tracer process during the experiment. Keep these ports, topics and databases separate from running services.

~~~sh
python3.11 -m venv "$HOME/.local/share/spark-stream-tracer-lab-venv"
. "$HOME/.local/share/spark-stream-tracer-lab-venv/bin/activate"
python -m pip install -r live/requirements.txt pyspark==3.2.3
export KAFKA_HOME=/path/to/kafka_2.13-3.9.1
./live/run-lab.sh
~~~

The lab reads the actual ORC outputs and checkpoint commits. A test publisher forwards native Spark progress and emits a checkpoint log in the documented format after finding its real marker. It sends a delayed manifest on the trusted topic for only one query. This tests live delivery and correlation without requiring a production log shipper or modifying an existing Spark job.

A successful run reports two committed batches from concurrent queries, one
verified file set, one committed batch without file evidence and one failed
attempt. The lab exercises Kafka delivery, retry and tracer restart on local
storage. Production log collection and live HDFS output require separate validation.
