# Integration lab

This lab uses Apache Kafka 3.9.1 on a local KRaft broker, Apache Spark 3.5.8 in
local mode and Hadoop 3.3.4 MiniDFSCluster. Use an empty broker and a fresh
MiniDFSCluster directory per run. All traffic and data are synthetic.

1. Start a test Kafka broker and create a topic named `lineage-fixture`
   with two partitions and replication factor 1.
2. Run `sbt 'run /tmp/lineage-hdfs'` from `lab/hdfs` and wait for
   `/tmp/lineage-hdfs/ready`. The file contains the HDFS URI.
3. Run the capture job from the repository root.

```sh
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.8 \
  lab/spark_lab.py collect /tmp/lineage-capture \
  --hdfs "$(cat /tmp/lineage-hdfs/ready)" --kafka 127.0.0.1:39192
java -jar target/scala-2.12/spark-streaming-lineage-assembly-0.1.0.jar analyze \
  /tmp/lineage-capture/progress.ndjson /tmp/lineage-capture/checkpoint.json \
  /tmp/lineage-capture/metadata "$(cat /tmp/lineage-capture/sink.txt)" \
  > /tmp/lineage-capture/report.json
python3 lab/spark_lab.py verify /tmp/lineage-capture
touch /tmp/lineage-hdfs/stop
```

Spark restarts twice from the same checkpoint and writes new Parquet files
for each input group. The verifier derives the expected file associations
independently by reading payload identifiers and physical file names from the
Parquet output.

## Observed results

The lab passed with three logical batches, three distinct Spark run IDs and
a single checkpoint query ID. Each batch contained 12 synthetic records.
The three verified file sets and Kafka offset ranges matched 36 records read
back from Parquet. Separately, the same progress capture was reordered and
duplicated. Removing or replacing its manifest files produced explicit
missing, compacted and invalid diagnostics with no file associations.
