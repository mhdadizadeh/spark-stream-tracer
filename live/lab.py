"""Integration with a disposable Kafka broker and Spark 3.2.3 foreachBatch."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import json
import os
import signal
import subprocess
import sys
import time

from kafka import KafkaProducer
from pyspark.sql import SparkSession


def wait(check, timeout=45):
    for _ in range(timeout * 4):
        value = check()
        if value:
            return value
        time.sleep(0.25)
    raise RuntimeError("timed out waiting for live tracer")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("work", type=Path)
    parser.add_argument("--broker", required=True)
    args = parser.parse_args()
    work = args.work.resolve()
    spark = (SparkSession.builder.appName("private Spark tracer lab")
             .master("local[4]").config("spark.ui.enabled", "false")
             .config("spark.sql.shuffle.partitions", "2").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    assert spark.version == "3.2.3"
    producer = KafkaProducer(bootstrap_servers=args.broker, acks="all")
    database = work / "live.db"
    process = None
    log = (work / "watch.log").open("ab")

    def start_tracer():
        global_args = [sys.executable, "-u", "-m", "live.tracer", "watch", "--db", str(database),
                       "--broker", args.broker, "--topic", "messages", "--manifest-topic", "evidence"]
        p = subprocess.Popen(global_args, stdout=log, stderr=log)
        return p

    def send(topic, value, partition=0):
        payload = value if isinstance(value, str) else json.dumps(value)
        return producer.send(topic, payload.encode(), partition=partition).get(timeout=15)

    def reports():
        if not database.is_file():
            return {}
        from live.tracer import Store
        from contextlib import closing
        with closing(Store(database, read_only=True)) as store:
            return {(r["queryId"], r["batchId"]): r for r in store.snapshots()}

    def launch(label, fail=False):
        checkpoint = work / label / "checkpoint"
        attempts = work / label / ("failed-attempt" if fail else "successful-attempt")
        def write(df, batch):
            (df.selectExpr("CAST(value AS STRING) AS value", "partition", "offset")
             .write.mode("error").orc(str(attempts / str(batch)), compression="zstd"))
            if fail:
                raise RuntimeError("intentional failure after ORC commit")
        query = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", args.broker)
                 .option("subscribe", "input").option("startingOffsets", "earliest").load()
                 .writeStream.foreachBatch(write).option("checkpointLocation", str(checkpoint))
                 .trigger(once=True).start())
        return query, checkpoint, attempts

    def collect(job):
        q, ck, dest = job
        assert q.awaitTermination(150)
        p = next(p for p in reversed(q.recentProgress) if p["numInputRows"])
        batch = p["batchId"]
        marker = ck / "commits" / str(batch)
        assert marker.is_file() and marker.read_text().startswith("v1")
        files = sorted((dest / str(batch)).glob("part-*.orc"))
        actual = spark.read.format("orc").load([str(f) for f in files]).collect()
        assert len(actual) == 8 and {r.value for r in actual} == {f"event-{i}" for i in range(8)}
        assert {(r.partition, r.offset) for r in actual} == {(i % 2, i // 2) for i in range(8)}
        return p, marker, [f.as_uri() for f in files]

    def sends_commit(p, marker):
        send("messages", f"INFO [id = {p['id']}, runId = {p['runId']}] "
             f"Renamed temp file {marker}.tmp to {marker}", partition=1)

    try:
        process = start_tracer()
        wait(lambda: b'"event":"ready"' in (work / "watch.log").read_bytes())
        for i in range(8):
            send("input", f"event-{i}", i % 2)

        failed, old_checkpoint, old_dest = launch("retry", fail=True)
        try:
            failed.awaitTermination(150)
        except Exception as error:
            assert "intentional failure after ORC commit" in str(error), str(error)
        else:
            raise AssertionError("expected failed foreachBatch")
        failed_id, failed_run = failed.id, failed.runId
        assert not (old_checkpoint / "commits" / "0").exists()
        orphans = sorted((old_dest / "0").glob("part-*.orc"))
        assert orphans
        failure = dict(type="failure", queryId=failed_id, runId=failed_run, batchId=0)
        send("messages", f"ERROR [id = {failed_id}, runId = {failed_run}] Failed to process batch 0")
        for file in orphans:
            send("messages", f"DEBUG [id = {failed_id}, runId = {failed_run}] "
                 f"Merging data from temporary output to {file.as_uri()}: duration 1 ms")
        send("evidence", dict(failure, type="manifest", files=[f.as_uri() for f in orphans]))
        wait(lambda: reports().get((failed_id, "0"), {}).get("status") == "failed")

        # Both real Spark queries run at once, with separate checkpoints and batch ID 0.
        first = launch("retry")
        parallel = launch("parallel")
        first_active, parallel_active = first[0].isActive, parallel[0].isActive
        assert first_active and parallel_active
        with ThreadPoolExecutor(max_workers=2) as pool:
            a = pool.submit(collect, first)
            b = pool.submit(collect, parallel)
            p, marker, paths = a.result()
            other, other_marker, _ = b.result()
        assert p["id"] == failed_id and p["runId"] != failed_run
        assert p["batchId"] == other["batchId"] == 0 and p["id"] != other["id"]

        # Interleave two Kafka partitions and two query IDs. One manifest arrives late.
        send("messages", "--STREAMING-QUERY-PROGRESS-- " + json.dumps(other), partition=0)
        sends_commit(p, marker)
        sends_commit(other, other_marker)
        send("messages", "--STREAMING-QUERY-PROGRESS-- " + json.dumps(p), partition=0)
        wait(lambda: len(reports()) == 2 and all(r["status"] == "committed" for r in reports().values()))
        assert all(not r["fileEvidence"]["files"] for r in reports().values())
        baseline = (work / "watch.log").read_bytes().count(b'"event":"ready"')
        process.kill()
        process.wait(timeout=15)
        process = start_tracer()
        wait(lambda: (work / "watch.log").read_bytes().count(b'"event":"ready"') > baseline)
        send("evidence", dict(type="manifest", queryId=p["id"], runId=p["runId"],
                              batchId=p["batchId"], files=paths))
        send("messages", "--STREAMING-QUERY-PROGRESS-- " + json.dumps(p))
        last = send("messages", failure)

        def consumed():
            from contextlib import closing
            from live.tracer import Store
            with closing(Store(database, read_only=True)) as store:
                return (store.offset(last.topic, last.partition) or 0) > last.offset

        wait(consumed)
        wait(lambda: reports().get((failed_id, "0"), {}).get("status") == "verified")
        rows = reports()
        assert rows[(failed_id, "0")]["fileEvidence"]["files"] == sorted(paths)
        assert rows[(other["id"], "0")]["fileEvidence"]["status"] == "unavailable"
        assert len(rows[(failed_id, "0")]["attempts"]) == 2
        from contextlib import closing
        from live.tracer import Store
        with closing(Store(database, read_only=True)) as store:
            moves = store.observed_writes()
        assert {m["file"] for m in moves if m["runId"] == failed_run} == {f.as_uri() for f in orphans}
        ranges = rows[(failed_id, "0")]["attempts"]
        observed = next(r for r in ranges if r["commit"])["sources"][0]["ranges"]
        assert {(r["partition"], r["endExclusive"]) for r in observed} == {(0, "4"), (1, "4")}
        assert all(r["startInclusive"] is None for r in observed)
        summary = dict(spark=spark.version, concurrent_queries=2, committed_batches=2,
                       verified_file_sets=1, verified_orc_files=len(paths),
                       committed_without_file_evidence=1, failed_attempts=1,
                       orphan_files_observed_at_run_level=len(moves), orphan_files_excluded=len(orphans), tracer_hard_restart=True,
                       late_manifest=True, duplicate_events=True,
                       independently_read_rows=16)
        (work / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
        print(json.dumps(summary, sort_keys=True))
    finally:
        if process and process.poll() is None:
            process.send_signal(signal.SIGINT)
            try:
                process.wait(timeout=8)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
        log.close()
        producer.close(timeout=5)
        spark.stop()


if __name__ == "__main__":
    main()
