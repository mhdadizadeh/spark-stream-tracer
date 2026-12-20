#!/usr/bin/env bash
# Start a private broker and MiniDFS, crash a disposable local Spark driver and recover.
set -euo pipefail
umask 077
cd "$(dirname "$0")/.."
: "${KAFKA_HOME:?Point KAFKA_HOME at a Kafka 3.9.1 binary distribution}"
bin="$KAFKA_HOME/bin"
count=${1:-200}
[[ "$count" =~ ^[1-9][0-9]*$ && $count -ge 10 ]] || { echo "Use at least 10 batches"; exit 2; }
PYSPARK_PYTHON=$(command -v python3)
export SPARK_LOCAL_IP=127.0.0.1 PYSPARK_PYTHON
version=$(python3 -c 'import pyspark; print(pyspark.__version__)')
root=$(mktemp -d "${TMPDIR:-/tmp}/lineage.XXXXXXXX")
echo "Spark $version, results in $root"
broker_pid=
hdfs_pid=
cleanup() {
  touch "$root/stop"
  if [[ -n "${broker_pid:-}" ]]; then kill "$broker_pid" 2>/dev/null || true; wait "$broker_pid" || true; fi
  if [[ -n "${hdfs_pid:-}" ]]; then wait "$hdfs_pid" || true; fi
}
trap cleanup EXIT
sbt -batch test assembly > "$root/build.log" 2>&1
python3 -m unittest discover -s lab
python3 -m unittest discover -s tools
(cd lab/hdfs && exec sbt -batch "run $root") > "$root/hdfs.log" 2>&1 &
hdfs_pid=$!
read -r port controller < <(python3 - <<'PY'
import socket
with socket.socket() as a, socket.socket() as b:
    for s in (a, b):
        s.bind(("127.0.0.1", 0))
    print(a.getsockname()[1], b.getsockname()[1])
PY
)
broker=127.0.0.1:$port
cat > "$root/server.properties" <<EOF
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@127.0.0.1:$controller
listeners=PLAINTEXT://$broker,CONTROLLER://127.0.0.1:$controller
advertised.listeners=PLAINTEXT://$broker
controller.listener.names=CONTROLLER
inter.broker.listener.name=PLAINTEXT
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
log.dirs=$root/kafka
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
group.initial.rebalance.delay.ms=0
EOF
export KAFKA_HEAP_OPTS="-Xms128m -Xmx512m" LOG_DIR="$root/broker-logs"
"$bin/kafka-storage.sh" format -t "$("$bin/kafka-storage.sh" random-uuid)" -c "$root/server.properties" > "$root/format.log"
"$bin/kafka-server-start.sh" "$root/server.properties" > "$root/kafka.log" 2>&1 &
broker_pid=$!
ready=false
for _ in {1..180}; do
  kill -0 "$broker_pid" "$hdfs_pid"
  if [[ -s "$root/ready" ]] && (echo >/dev/tcp/127.0.0.1/"$port") 2>/dev/null; then ready=true; break; fi
  sleep 1
done
[[ "$ready" == true ]] || { echo "MiniDFS or Kafka startup timed out"; exit 1; }
"$bin/kafka-topics.sh" --bootstrap-server "$broker" --create --topic lineage-fixture --partitions 2 --replication-factor 1
submit() {
  spark-submit --master 'local[2]' --conf "spark.jars.ivySettings=$PWD/lab/ivysettings.xml" \
    --packages "org.apache.spark:spark-sql-kafka-0-10_2.12:$version" \
    lab/spark_lab.py "$1" "$root" --hdfs "$(cat "$root/ready")" --kafka "$broker" --batches "$count"
}
rc=0
submit crash > "$root/crash.log" 2>&1 || rc=$?
[[ $rc == 73 && -f "$root/halt-requested" ]] || { echo "Unexpected crash status $rc"; exit 1; }
echo "Driver halted after batch 4 (exit 73). Recovering from checkpoint."
submit recover > "$root/recover.log" 2>&1
java -jar target/scala-2.12/spark-streaming-lineage-assembly-0.1.0.jar analyze \
  "$root/progress.ndjson" "$root/checkpoint.json" "$root/metadata" "$(cat "$root/sink.txt")" \
  > "$root/report.json"
python3 lab/spark_lab.py verify "$root"
python3 lab/replay.py "$root" target/scala-2.12/spark-streaming-lineage-assembly-0.1.0.jar
