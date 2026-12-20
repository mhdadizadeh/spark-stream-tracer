"""Check the shape of the benchmark and reject silent under-counting."""
import json
from pathlib import Path
import tempfile
import unittest

import fixture


class BenchmarkTest(unittest.TestCase):
    def test_multiple_partitions_and_files(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            fixture.generate(root, 2, 4, 3)
            events = [json.loads(s) for s in (root / "progress.ndjson").read_text().splitlines()]
            self.assertEqual(events[1]["numInputRows"], 40)
            self.assertEqual(events[1]["sources"][0]["endOffset"]["events"],
                             {str(p): 20 for p in range(4)})
            self.assertEqual(len((root / "metadata" / "1").read_text().splitlines()), 4)

    def test_rejects_missing_partition(self):
        with tempfile.TemporaryDirectory() as tmp:
            report = Path(tmp) / "report.json"
            source = dict(startInclusive="0", endExclusive="10", topic="events",
                          partition=0, sourceIndex=0)
            batch = dict(batchId="0", fileEvidence="verified", offsetEvidence="observed",
                         files=[fixture.SINK + "/part-000000.parquet"], sources=[source])
            report.write_text(json.dumps(dict(batches=[batch], unobservedBatchRanges=[])))
            with self.assertRaises(AssertionError):
                fixture.verify(report, 1, 2, 1)
