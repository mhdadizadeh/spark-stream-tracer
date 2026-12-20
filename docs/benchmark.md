# Offline benchmark

Run the following on Linux with GNU time, Python 3 and a JDK.

~~~sh
sbt assembly
./tools/benchmark.sh > measurements.csv
~~~

Each trial starts a fresh JVM, opens one manifest per batch, parses the
progress export and writes a pretty-printed JSON report. After timing,
the validator checks every batch ID, topic, partition, half-open range
and file path. Generation and verification are outside the timed interval.

The measurements below used a Linux VM with four virtual CPUs, Temurin
8, a 64 MiB initial heap, a 512 MiB maximum heap and a local filesystem.
The Kafka and MiniDFS lab processes had stopped. Filesystem caches were
left intact. Timings reflect one shared VM, including JVM startup.

| Batches | Partitions per batch | Files per batch | Progress KiB | Manifest KiB | Report KiB | Three runs (seconds) | Median (seconds) | Max RSS (MiB) |
| ---: | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: |
| 1,000 | 1 | 1 | 326.8 | 92.8 | 498.9 | 2.77, 4.05, 3.81 | 3.81 | 116.4 |
| 1,000 | 32 | 1 | 1,030.2 | 92.8 | 5,751.1 | 2.54, 3.01, 3.05 | 3.01 | 176.7 |
| 1,000 | 1 | 32 | 326.8 | 3,096.7 | 2,473.5 | 2.92, 2.17, 2.37 | 2.37 | 154.8 |
| 1,000 | 32 | 32 | 1,030.2 | 3,096.7 | 7,725.7 | 2.54, 4.17, 3.12 | 3.12 | 191.5 |
| 10,000 | 1 | 1 | 3,297.5 | 927.7 | 5,016.4 | 3.93, 3.22, 2.97 | 3.22 | 248.8 |

The first four shapes hold the batch count constant while varying the
number of partition ranges and file paths. The last shape measures the
cost of opening 10,000 individual manifests. The script counts input
bytes before parsing, including line terminators. Peak resident memory
includes the JVM and native allocations.

These measurements describe offline analysis only. They do not measure
Kafka throughput, Spark processing latency or HDFS bandwidth. The analyzer
materializes the report in memory. Check heap sizing with representative
input before increasing the observation limit.

The 1,000-batch baseline had a higher median time than the 10,000-batch
case. With three trials, concurrent VM load and no cache control, the
relative timings do not establish a scaling trend. Use the script on an
isolated host before making capacity decisions.
