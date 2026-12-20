# Offline benchmark

Three cold JVM invocations analyzed the same 10,000 synthetic micro-batches.
Each observation had one Kafka partition and one one-file manifest. The test
includes opening 10,000 small metadata files and writing the complete JSON
report. The validator checked every output range and path against the generator.

| Run | Wall time | Peak resident memory |
| --- | ---: | ---: |
| 1 | 5.03 s | 189,276 KiB |
| 2 | 4.35 s | 188,388 KiB |
| 3 | 4.57 s | 187,024 KiB |

The test used a Linux VM exposing 4 vCPUs, Temurin 8, a 256 MiB JVM heap cap,
and the host's local file system. These are measurements of offline analysis
on one machine. Kafka delivery latency, Spark processing and HDFS IO are
outside this benchmark.

```sh
sbt assembly
python3 tools/fixture.py /tmp/lineage-bench --batches 10000
/usr/bin/time -f 'elapsed=%e cpu=%P peak_kib=%M' \
  java -Xms64m -Xmx256m -XX:ActiveProcessorCount=4 \
  -jar target/scala-2.12/spark-streaming-lineage-assembly-0.1.0.jar analyze \
  /tmp/lineage-bench/progress.ndjson /tmp/lineage-bench/checkpoint.json \
  /tmp/lineage-bench/metadata hdfs://example.test/events > /tmp/lineage-bench/report.json
python3 tools/fixture.py /tmp/lineage-bench --batches 10000 --verify /tmp/lineage-bench/report.json
```
