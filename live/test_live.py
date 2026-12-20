import json
from pathlib import Path
import tempfile
import unittest

from live.tracer import Store, decode

Q = "10000000-0000-0000-0000-000000000001"
R = "10000000-0000-0000-0000-000000000002"
S = "10000000-0000-0000-0000-000000000003"
P = {"id": Q, "runId": R, "batchId": 2, "numInputRows": 1,
     "sources": [{"description": "KafkaV2[x]", "startOffset": {"x": {"0": 0}},
                  "endOffset": {"x": {"0": 1}}}], "sink": {"description": "ForeachBatchSink"}}


class LiveTest(unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.path = Path(work.name) / "trace.db"
        self.store = Store(self.path)
        self.addCleanup(self.store.close)

    def send(self, offset, event, partition=0):
        return self.store.ingest("logs", partition, offset, event.encode())

    def signal(self, kind, run=R, **extra):
        return json.dumps(dict(type=kind, queryId=Q, runId=run, batchId=2, **extra))

    def test_driver_line_decoding(self):
        raw = f"INFO [id = {Q}, runId = {R}] Renamed temp file /tmp/x to hdfs://example.test/ck/commits/2"
        self.assertEqual(decode(raw)["type"], "commit")
        self.assertIsNone(decode(raw.replace("/commits/", "/offsets/")))
        self.assertIsNone(decode(raw.replace(f"[id = {Q}, runId = {R}]", "")))

    def test_offsets_then_corroboration_from_late_logs(self):
        self.send(0, self.signal("manifest", files=["hdfs://example.test/x.orc"]), partition=1)
        self.send(1, self.signal("commit"))
        self.assertEqual(self.store.snapshots()[0]["status"], "committed")
        self.send(2, "logger --STREAMING-QUERY-PROGRESS-- " + json.dumps(P))
        row = self.store.snapshots()[0]
        self.assertEqual(row["status"], "verified")
        self.assertEqual(row["fileEvidence"]["files"], ["hdfs://example.test/x.orc"])
        self.assertEqual(row["attempts"][0]["sources"][0]["ranges"][0]["endExclusive"], "1")

    def test_persistence_restart_and_duplicate_at_new_position(self):
        sample = self.signal("commit")
        self.send(0, sample)
        self.store.close()
        self.store = Store(self.path)
        self.addCleanup(self.store.close)
        self.assertEqual(self.store.offset("logs", 0), 1)
        self.assertEqual(self.send(0, sample), "duplicate")
        self.assertEqual(self.send(1, sample), "duplicate")
        self.assertEqual(len(self.store.snapshots()), 1)
        self.assertEqual(self.store.offset("logs", 0), 2)

    def test_retry_and_query_isolation(self):
        self.send(0, self.signal("failure"))
        self.send(1, self.signal("manifest", files=["hdfs://example.test/orphan.orc"]))
        self.send(2, self.signal("commit", run=S))
        self.send(3, json.dumps(dict(P, runId=S)))
        self.send(4, json.dumps(dict(P, id=S, runId=Q)))
        rows = {r["queryId"]: r for r in self.store.snapshots()}
        self.assertEqual(rows[Q]["status"], "committed")
        self.assertEqual(rows[Q]["fileEvidence"]["files"], [])
        self.assertEqual(rows[S]["status"], "observed")

    def test_invalid_input_does_not_skip_the_next_message(self):
        self.assertEqual(self.send(0, '{"type":"commit","queryId":"bad"}'), "invalid")
        self.assertEqual(self.send(1, self.signal("commit")), "applied")
        self.assertEqual(self.store.offset("logs", 0), 2)

    def test_progress_does_not_claim_missing_offset_or_use_float(self):
        progress = dict(P, sources=[{"description": "KafkaV2[x]", "startOffset": None,
                                    "endOffset": '{"x":{"0":9007199254740993}}'}])
        e = decode(json.dumps(progress))
        r = e["sources"][0]["ranges"][0]
        self.assertIsNone(r["startInclusive"])
        self.assertEqual(r["endExclusive"], "9007199254740993")

    def test_conflicting_manifests(self):
        self.send(0, self.signal("commit"))
        self.send(1, json.dumps(P))
        for i in [2, 3]:
            self.send(i, self.signal("manifest", files=[f"hdfs://example.test/{i}.orc"]))
        self.assertEqual(self.store.snapshots()[0]["status"], "conflict")
        self.assertEqual(self.store.snapshots()[0]["fileEvidence"]["files"], [])

    def test_naked_write_log_is_not_a_batch_commit(self):
        self.assertIsNone(decode("FileFormatWriter: Write Job 123 committed."))
        self.assertIsNone(decode("DEBUG Merging data to hdfs://example.test/x.orc"))

    def test_driver_failure_has_the_attempt_and_batch(self):
        raw = f"ERROR [id = {Q}, runId = {R}] HiveWriter: Failed to process batch 2"
        self.assertEqual(decode(raw), dict(type="failure", queryId=Q, runId=R, batchId=2))

    def test_untrusted_manifest_is_skipped(self):
        raw = self.signal("manifest", files=["hdfs://example.test/x.orc"]).encode()
        self.assertEqual(self.store.ingest("logs", 0, 0, raw, allow_manifest=False), "invalid")
        self.assertFalse(self.store.snapshots())
        self.assertEqual(self.store.offset("logs", 0), 1)

    def test_move_with_run_context_is_available_without_batch_attribution(self):
        raw = (f"DEBUG [id = {Q}, runId = {R}] Merging data from temp "
               "to hdfs://example.test/warehouse/part-1.orc: duration 1 ms")
        self.assertEqual(self.send(0, raw), "applied")
        self.assertEqual(self.store.observed_writes(), [
            dict(queryId=Q, runId=R, file="hdfs://example.test/warehouse/part-1.orc")])
        self.assertEqual(self.store.snapshots(), [])

    def test_bind_source_uses_cluster_and_topic_roles_before_resume(self):
        self.store.bind_source("cluster-a", ["logs"], ["evidence"])
        self.send(10, self.signal("commit"))
        with Store(self.path) as reopened:
            reopened.bind_source("cluster-a", ["logs", "logs"], ["evidence"])
            self.assertEqual(reopened.offset("logs", 0), 11)
            for identity in [("cluster-b", ["logs"], ["evidence"]),
                             ("cluster-a", ["logs", "different"], ["evidence"]),
                             ("cluster-a", ["evidence"], ["logs"])]:
                with self.assertRaisesRegex(ValueError, "different Kafka source"):
                    reopened.bind_source(*identity)
            self.assertEqual(reopened.offset("logs", 0), 11)

    def test_unbound_nonempty_database_cannot_be_adopted(self):
        self.send(8, self.signal("commit"))
        with self.assertRaisesRegex(ValueError, "no Kafka source identity"):
            self.store.bind_source("cluster-a", ["logs"], [])

    def test_unknown_cluster_cannot_be_bound(self):
        with self.assertRaisesRegex(ValueError, "cluster ID"):
            self.store.bind_source(None, ["logs"], [])

    def test_read_only_report_cannot_create_or_mutate_a_database(self):
        import subprocess
        import sys
        missing = self.path.with_name("missing.sqlite3")
        cmd = [sys.executable, "-B", "-m", "live.tracer", "report", "--db"]
        failed = subprocess.run(cmd + [str(missing)], capture_output=True, text=True)
        self.assertNotEqual(failed.returncode, 0)
        self.assertIn("does not exist", failed.stderr)
        self.assertNotIn("Traceback", failed.stderr)
        self.assertFalse(missing.exists())
        self.send(0, self.signal("commit"))
        read = subprocess.run(cmd + [str(self.path)], capture_output=True, text=True, check=True)
        self.assertEqual(json.loads(read.stdout)[0]["status"], "committed")
        with Store(self.path, read_only=True) as snapshot:
            import sqlite3
            with self.assertRaisesRegex(sqlite3.OperationalError, "readonly"):
                snapshot.ingest("logs", 0, 1, self.signal("commit").encode())
