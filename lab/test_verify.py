"""Mutation tests for the independent, local-only lab verifier."""
import json
import tempfile
import unittest
from argparse import Namespace
from pathlib import Path

from spark_lab import verify


class VerificationTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        events = [dict(batchId=i, id="query", runId="old" if i == 0 else "new")
                  for i in range(3)]
        (self.root / "progress.ndjson").write_text(
            "\n".join(json.dumps(event) for event in events))
        truth, self.batches = {}, []
        for i in range(3):
            path = f"file:///data/{i}.parquet"
            truth[str(i)] = [dict(topic="test", partition=0, offset=n, file=path)
                             for n in range(2*i, 2*i+2)]
            source = dict(topic="test", partition=0, sourceIndex=0,
                          startInclusive=str(2*i) if i else None, endExclusive=str(2*i+2))
            self.batches.append(dict(batchId=str(i), files=[path],
                                     runIds=[events[i]["runId"]], fileEvidence="verified",
                                     sources=[source], offsetEvidence="observed" if i else "partial"))
        (self.root / "truth.json").write_text(json.dumps(truth))
        (self.root / "metadata").mkdir()
        for i in range(3):
            (self.root / "metadata" / str(i)).touch()

    def check(self):
        (self.root / "report.json").write_text(json.dumps(dict(queryId="query", batches=self.batches)))
        verify(Namespace(workspace=self.root))

    def test_exact_capture(self):
        self.check()

    def test_inflated_end(self):
        self.batches[1]["sources"][0]["endExclusive"] = "5"
        with self.assertRaises(AssertionError):
            self.check()

    def test_earlier_start(self):
        self.batches[1]["sources"][0]["startInclusive"] = "1"
        with self.assertRaises(AssertionError):
            self.check()

    def test_missing_later_start(self):
        self.batches[1]["sources"][0]["startInclusive"] = None
        with self.assertRaises(AssertionError):
            self.check()

    def test_duplicate_partition(self):
        self.batches[0]["sources"] *= 2
        with self.assertRaises(AssertionError):
            self.check()

    def test_wrong_batch_id(self):
        self.batches[2]["batchId"] = "3"
        with self.assertRaises(AssertionError):
            self.check()

    def test_compacted_batch(self):
        (self.root / "metadata" / "1").rename(self.root / "metadata" / "1.compact")
        self.batches[1].update(files=[], fileEvidence="unavailable",
                               fileEvidenceReason="compacted_manifest")
        self.check()

    def test_wrong_run_id_after_restart(self):
        for batch in self.batches:
            batch["runIds"] = ["old"]
        with self.assertRaises(AssertionError):
            self.check()

    def test_unknown_first_boundary_cannot_be_reported_as_observed(self):
        self.batches[0]["offsetEvidence"] = "observed"
        with self.assertRaises(AssertionError):
            self.check()

    def test_wrong_file(self):
        self.batches[0]["files"] = self.batches[1]["files"]
        with self.assertRaises(AssertionError):
            self.check()
