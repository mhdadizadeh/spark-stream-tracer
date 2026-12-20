# Recovery and compaction lab

Run this experiment in a disposable Linux development environment. The
runner creates a fresh Kafka KRaft broker, topic, Hadoop MiniDFSCluster
and Spark checkpoint. It uses synthetic records and local processes.
The first Spark driver deliberately halts with exit code 73 after a
committed micro-batch. Leave existing clusters out of the experiment.

## Prerequisites

Use Bash, a JDK (tested with Temurin 8), sbt, the Kafka 3.9.1 binary
distribution and Python 3.11. Install PySpark in an isolated environment
so `spark-submit` and Python resolve the same version. The first run
requires access to Maven Central. Use a temporary directory with no spaces
in its path and enough free space for the broker, MiniDFS and logs.

```sh
python3 -m venv /tmp/lineage-venv
. /tmp/lineage-venv/bin/activate
python3 -m pip install pyspark==3.5.8
export KAFKA_HOME=/path/to/kafka_2.13-3.9.1
```

## One command from the repository root

```sh
./lab/run.sh
```

The default is 200 batches. For a smoke test, run `./lab/run.sh 10`.
Use a fresh virtual environment with `pyspark==3.4.4` to repeat on the
other tested version. The runner prints the working directory at startup.
It shuts down the broker and MiniDFS on exit and retains test data and
logs in that directory for inspection. Delete that directory when done.
Inspect `build.log`, `kafka.log`, `hdfs.log`, `crash.log` and `recover.log`
inside it if the run fails.

## What the assertions establish

1. Produce two records per batch across two equally populated partitions.
   Limit consumption to two offsets per trigger. Use a built-in Parquet
   file sink, a compaction interval of ten and retained commit logs.
2. Persist progress through batch 4, halt the local driver and restart
   with the same checkpoint. Require a single query ID, two run IDs,
   consecutive batch IDs and two input records in every batch.
3. Read the Parquet files by glob directly, bypassing the file sink log.
   Validate the unique payloads and the full set of Kafka partition/offset
   pairs. Derive each batch from its known per-partition offset and compare
   physical file names and exact half-open ranges against the CLI report.
   The first start may be unknown. A compacted batch must have no attributed
   files and must carry the compaction diagnostic.
4. Replay a temporary copy with duplicate and reordered progress. Require
   identical output. Inject a missing observation, a missing manifest,
   invalid JSON and conflicting offsets. Check each diagnostic and ensure
   the later batches stay unchanged.

This is a local recovery test with a single broker and a single DataNode.
The failure occurs after commit and before the next trigger. It does not
exercise an interrupted write, broker loss, replicated storage failures
or the throughput of a distributed cluster.

## Compatibility results

Each row is a separate local run using synthetic records, two Kafka partitions,
Kafka 3.9.1, Hadoop MiniDFSCluster 3.3.4, Python 3.11 and Temurin 8. The Spark
Kafka connector matched the PySpark version. The analyzer used the same JAR.

| Spark | Batches before / after halt | Rows read back | Physical files | Exact file sets | Compacted sets withheld | Replay checks |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| 3.4.4 | 5 / 195 | 400 | 400 | 180 | 20 | Passed |
| 3.5.8 | 5 / 195 | 400 | 400 | 180 | 20 | Passed |

Both reports contained 400 partition ranges. All 400 end boundaries and
398 available start boundaries matched the readback. The first two starts
were unknown. Each report attributed 360 files and withheld 40 files at
compaction points. Each had two distinct run IDs, a stable query ID and
no unobserved batch IDs between 0 and 199. The independent readback checked
the physical files even where the analyzer withheld attribution.

These results apply to the pinned versions and configuration above. For an
example investigation, see the [recovery walkthrough](../docs/recovery.md).
