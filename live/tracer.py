"""Consume Spark logs and persist batch evidence and Kafka offsets together."""
import argparse
from collections import defaultdict
from contextlib import closing
import fcntl
import json
from pathlib import Path
import re
import sqlite3
from urllib.parse import urlsplit
from uuid import UUID

MARKER = "--STREAMING-QUERY-PROGRESS--"
CONTEXT = re.compile(r"\[id = ([0-9a-f-]{36}), runId = ([0-9a-f-]{36})\]")
CHECKPOINT = re.compile(r"Renamed temp file \S+ to (\S+/commits/(\d+))\s*$")
FAILURE = re.compile(r"(?:Failed to process|Error processing) batch (\d+)\b", re.I)
FILE_MOVE = re.compile(r"(?:Merging data .*? to |Moved src: .*? to dest: )(\S+?)(?:: duration\b|\s*$)")
MAX_INT = 2**63 - 1
MAX_BYTES = 1024 * 1024


def number(value):
    if type(value) is str and re.fullmatch(r"[0-9]{1,19}", value):
        value = int(value)
    if type(value) is not int or not 0 <= value <= MAX_INT:
        raise ValueError("expected nonnegative 64-bit integer")
    return value


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def decode_offsets(raw):
    obj = json.loads(raw) if isinstance(raw, str) else raw
    return {(topic, number(partition)): number(offset)
            for topic, parts in ({} if obj is None else obj).items()
            for partition, offset in parts.items()}


def identifier(value):
    return str(UUID(value))


def parse_files(values):
    if not isinstance(values, list):
        raise ValueError("expected file list")
    for value in values:
        uri = urlsplit(value)
        if (not uri.scheme or not uri.path.startswith("/") or uri.query or uri.fragment
                or uri.username or any(p in {"..", "_temporary", ".hive-staging"} for p in uri.path.split("/"))
                or any(c.isspace() for c in value)):
            raise ValueError("expected final file URI")
    return sorted(set(values))


def decode(text):
    if MARKER in text:
        raw = json.loads(text.split(MARKER, 1)[1].strip())
    elif text.lstrip().startswith("{"):
        raw = json.loads(text)
    elif (match := CHECKPOINT.search(text)) and (context := CONTEXT.search(text)):
        raw = dict(type="commit", queryId=context[1], runId=context[2], batchId=match[2])
    elif (failure := FAILURE.search(text)) and (context := CONTEXT.search(text)):
        raw = dict(type="failure", queryId=context[1], runId=context[2], batchId=failure[1])
    elif (move := FILE_MOVE.search(text)) and (context := CONTEXT.search(text)):
        return dict(type="file_observed", queryId=identifier(context[1]),
                    runId=identifier(context[2]), file=parse_files([move[1]])[0])
    else:
        return None

    kind = raw.get("type", "progress")
    if kind not in {"progress", "commit", "failure", "manifest"}:
        return None
    if kind == "progress" and number(raw["numInputRows"]) == 0:
        return None
    event = dict(type=kind, queryId=identifier(raw.get("queryId", raw.get("id"))),
                 runId=identifier(raw["runId"]), batchId=number(raw["batchId"]))
    if kind == "manifest":
        event["files"] = parse_files(raw["files"])
    elif kind == "progress":
        event["sources"] = []
        for source in raw["sources"]:
            if not source["description"].startswith("Kafka"):
                raise ValueError("unsupported Spark source")
            start = decode_offsets(source["startOffset"])
            end = decode_offsets(source["endOffset"])
            ranges = []
            for key in sorted(start.keys() | end.keys()):
                a, b = start.get(key), end.get(key)
                if a is not None and b is not None and a > b:
                    raise ValueError("reversed Kafka offsets")
                ranges.append(dict(topic=key[0], partition=key[1],
                                   startInclusive=str(a) if a is not None else None,
                                   endExclusive=str(b) if b is not None else None))
            event["sources"].append(dict(ranges=ranges))
    return event


def summarize(query, batch, events):
    runs = defaultdict(lambda: defaultdict(list))
    for event in events:
        runs[event["runId"]][event["type"]].append(event)
    committed = [r for r in runs.values() if r["commit"]]
    all_ranges = {canonical(e["sources"]) for r in runs.values() for e in r["progress"]}
    conflict = len(committed) > 1 or len(all_ranges) > 1 or any(r["failure"] for r in committed)
    files = []
    status = "observed" if all_ranges else "pending"
    if all(r["failure"] for r in runs.values()):
        status = "failed"
    if len(committed) == 1:
        winner = committed[0]
        status = "committed"
        conflict |= len(winner["manifest"]) > 1
        if not conflict and winner["progress"] and winner["manifest"]:
            status = "verified"
            files = winner["manifest"][0]["files"]
    if conflict:
        status = "conflict"
    return dict(queryId=query, batchId=str(batch), status=status,
                fileEvidence=dict(files=files, status="verified" if status == "verified" else "unavailable"),
                attempts=[dict(runId=run, commit=bool(r["commit"]), failed=bool(r["failure"]),
                               sources=r["progress"][0]["sources"] if r["progress"] and not conflict else [])
                          for run, r in sorted(runs.items())])


class Store:
    def __init__(self, path, *, read_only=False):
        if read_only:
            path = Path(path).resolve()
            if not path.is_file():
                raise FileNotFoundError(f"database does not exist: {path}")
            self.conn = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)
            return
        self.conn = sqlite3.connect(path)
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.executescript("""
            CREATE TABLE IF NOT EXISTS kafka_source(
                singleton INTEGER PRIMARY KEY CHECK(singleton = 1), identity TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS cursor(topic TEXT, part INTEGER, next INTEGER,
                                               PRIMARY KEY(topic, part));
            CREATE TABLE IF NOT EXISTS observed(query TEXT, run TEXT, file TEXT,
                                                 PRIMARY KEY(query, run, file));
            CREATE TABLE IF NOT EXISTS events(query TEXT, batch INTEGER, value TEXT,
                                               PRIMARY KEY(query, batch, value));
        """)

    def close(self):
        self.conn.close()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, traceback):
        self.close()

    def bind_source(self, cluster_id, log_topics, manifest_topics):
        if not cluster_id:
            raise ValueError("Kafka metadata did not include a cluster ID")
        identity = canonical(dict(cluster=cluster_id, logs=sorted(set(log_topics)),
                                  manifests=sorted(set(manifest_topics))))
        with self.conn:
            self.conn.execute("BEGIN IMMEDIATE")
            row = self.conn.execute("SELECT identity FROM kafka_source WHERE singleton=1").fetchone()
            if row:
                if row[0] != identity:
                    raise ValueError("database belongs to a different Kafka source; use a separate database")
                return
            used = self.conn.execute(
                "SELECT 1 FROM cursor UNION ALL SELECT 1 FROM events UNION ALL SELECT 1 FROM observed LIMIT 1"
            ).fetchone()
            if used:
                raise ValueError("database has no Kafka source identity; keep it for reports and use a new database")
            self.conn.execute("INSERT INTO kafka_source VALUES(1,?)", (identity,))

    def offset(self, topic, partition):
        row = self.conn.execute("SELECT next FROM cursor WHERE topic=? AND part=?",
                                (topic, partition)).fetchone()
        return row[0] if row else None

    def ingest(self, topic, partition, offset, raw, *, allow_manifest=True):
        with self.conn:
            current = self.offset(topic, partition)
            if current is not None and offset < current:
                return "duplicate"
            result = "ignored"
            try:
                if len(raw) > MAX_BYTES:
                    raise ValueError("oversized log")
                event = decode(raw.decode("utf-8"))
                if event and event["type"] == "manifest" and not allow_manifest:
                    raise ValueError("manifest received on an untrusted topic")
            except (ValueError, KeyError, TypeError, AttributeError, RecursionError):
                result, event = "invalid", None
            if event and event["type"] == "file_observed":
                change = self.conn.execute("INSERT OR IGNORE INTO observed VALUES(?,?,?)",
                                           (event["queryId"], event["runId"], event["file"]))
                result = "applied" if change.rowcount else "duplicate"
            elif event:
                change = self.conn.execute("INSERT OR IGNORE INTO events VALUES(?,?,?)",
                                           (event["queryId"], event["batchId"], canonical(event)))
                result = "applied" if change.rowcount else "duplicate"
            self.conn.execute("INSERT OR REPLACE INTO cursor VALUES(?,?,?)", (topic, partition, offset + 1))
            return result

    def observed_writes(self):
        return [dict(queryId=q, runId=r, file=f) for q, r, f in self.conn.execute(
            "SELECT query,run,file FROM observed ORDER BY query,run,file")]

    def snapshots(self):
        grouped = defaultdict(list)
        for q, b, value in self.conn.execute("SELECT query,batch,value FROM events ORDER BY query,batch"):
            grouped[q, b].append(json.loads(value))
        return [summarize(q, b, rows) for (q, b), rows in grouped.items()]


def consume(args, store):
    from kafka import KafkaConsumer, TopicPartition
    config = json.loads(args.client_config.read_text()) if args.client_config else {}
    if set(config) - {"security_protocol", "ssl_cafile", "ssl_certfile", "ssl_keyfile",
                      "sasl_mechanism", "sasl_plain_username", "sasl_plain_password"}:
        raise ValueError("unsupported Kafka client option")
    trusted = set(args.manifest_topic)
    topics = sorted(set(args.topic) | trusted)
    with closing(KafkaConsumer(bootstrap_servers=args.broker, enable_auto_commit=False,
                               auto_offset_reset="none", **config)) as consumer:
        partitions = []
        for topic in topics:
            numbers = consumer.partitions_for_topic(topic)
            if not numbers:
                raise RuntimeError(f"no Kafka partitions found for {topic}")
            partitions.extend(TopicPartition(topic, p) for p in sorted(numbers))
        # kafka-python 2.2.15 stores the cluster ID from the same consumer's Metadata response.
        # Reading it here ties the saved offsets to the connection that will consume them.
        store.bind_source(consumer._client.cluster.cluster_id, args.topic, trusted)
        consumer.assign(partitions)
        earliest = consumer.beginning_offsets(partitions)
        latest = consumer.end_offsets(partitions)
        for p in partitions:
            saved = store.offset(p.topic, p.partition)
            if saved is not None and not earliest[p] <= saved <= latest[p]:
                raise RuntimeError("saved Kafka offset is outside the broker range")
            consumer.seek(p, earliest[p] if saved is None else saved)
        print(canonical(dict(event="ready", partitions=len(partitions))), flush=True)
        for msg in consumer:
            result = store.ingest(msg.topic, msg.partition, msg.offset, msg.value or b"",
                                  allow_manifest=msg.topic in trusted)
            if result == "invalid":
                print(canonical(dict(event="invalid", partition=msg.partition, offset=msg.offset)), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="mode", required=True)
    live = modes.add_parser("watch")
    live.add_argument("--db", type=Path, required=True)
    live.add_argument("--broker", required=True)
    live.add_argument("--topic", action="append", required=True)
    live.add_argument("--manifest-topic", action="append", default=[])
    live.add_argument("--client-config", type=Path)
    report = modes.add_parser("report")
    report.add_argument("--db", type=Path, required=True)
    report.add_argument("--observed-writes", action="store_true")
    args = parser.parse_args()
    if args.mode == "report":
        try:
            with Store(args.db, read_only=True) as store:
                rows = store.observed_writes() if args.observed_writes else store.snapshots()
                print(json.dumps(rows, indent=2))
        except (FileNotFoundError, sqlite3.Error) as error:
            parser.error(str(error))
    else:
        with Path(str(args.db) + ".lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            try:
                with Store(args.db) as store:
                    consume(args, store)
            except KeyboardInterrupt:
                pass
            except (ValueError, RuntimeError) as error:
                parser.error(str(error))


if __name__ == "__main__":
    main()
