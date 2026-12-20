#!/usr/bin/env bash
set -euo pipefail
umask 077
cd "$(dirname "$0")/.."
: "${KAFKA_HOME:?Set KAFKA_HOME to an Apache Kafka 3.9.1 binary distribution}"
bin="$KAFKA_HOME/bin"
work=$(mktemp -d "${TMPDIR:-/tmp}/stream-tracer.XXXXXXXX")
echo "Experiment directory $work"
export SPARK_LOCAL_IP=127.0.0.1
export PYSPARK_PYTHON="$(command -v python3)"
export PYTHONPATH="$PWD${PYTHONPATH:+:$PYTHONPATH}"
export KAFKA_HEAP_OPTS="-Xms128m -Xmx512m"
export LOG_DIR="$work/broker-logs"
read -r port controller < <(python3 - <<'PY'
import socket
with socket.socket() as a, socket.socket() as b:
    for s in (a,b):
        s.bind(("127.0.0.1",0))
    print(a.getsockname()[1],b.getsockname()[1])
PY
)
broker=127.0.0.1:$port
cat > "$work/server.properties" <<EOF
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@127.0.0.1:$controller
listeners=PLAINTEXT://$broker,CONTROLLER://127.0.0.1:$controller
advertised.listeners=PLAINTEXT://$broker
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
log.dirs=$work/kafka
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
group.initial.rebalance.delay.ms=0
EOF
"$bin/kafka-storage.sh" format -t "$("$bin/kafka-storage.sh" random-uuid)" -c "$work/server.properties" > "$work/format.log"
"$bin/kafka-server-start.sh" "$work/server.properties" > "$work/kafka.log" 2>&1 &
broker_pid=$!
cleanup() { kill "$broker_pid" 2>/dev/null || true; wait "$broker_pid" || true; }
trap cleanup EXIT
ready=false
for _ in {1..120}; do
  kill -0 "$broker_pid"
  if (echo >/dev/tcp/127.0.0.1/"$port") 2>/dev/null; then ready=true; break; fi
  sleep 1
done
[[ "$ready" == true ]]
for topic in input messages evidence; do
  "$bin/kafka-topics.sh" --bootstrap-server "$broker" --create --topic "$topic" --partitions 2 --replication-factor 1
done
if ! spark-submit --master 'local[4]' --conf "spark.jars.ivySettings=$PWD/lab/ivysettings.xml" \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.2.3 live/lab.py "$work" --broker "$broker" > "$work/spark.log" 2>&1; then
  tail -45 "$work/spark.log" >&2
  exit 1
fi
cat "$work/summary.json"
