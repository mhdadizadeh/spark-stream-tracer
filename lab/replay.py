"""Inject missing, damaged, duplicate and conflicting evidence into a local copy."""
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile


def replay(root, jar):
    original = json.loads((root / "report.json").read_text())
    lines = (root / "progress.ndjson").read_text().splitlines()
    with tempfile.TemporaryDirectory() as temp:
        path = Path(temp)
        metadata = path / "metadata"
        shutil.copytree(root / "metadata", metadata)

        def analyze(events):
            log = path / "progress.ndjson"
            log.write_text("\n".join(events) + "\n")
            return json.loads(subprocess.check_output([
                "java", "-jar", jar, "analyze", log, root / "checkpoint.json", metadata,
                (root / "sink.txt").read_text().strip()]))

        assert analyze(lines[::-1] + [lines[0]]) == original
        conflict = json.loads(lines[2])
        end = conflict["sources"][0]["endOffset"]
        if isinstance(end, str):
            end = json.loads(end)
            conflict["sources"][0]["endOffset"] = end
        next(iter(end.values()))["0"] += 1
        (metadata / "1").unlink()
        (metadata / "3").write_text("v1\n{")
        damaged = analyze(lines[:4] + lines[5:] + [json.dumps(conflict)])
        records = {row["batchId"]: row for row in damaged["batches"]}
        assert damaged["unobservedBatchRanges"] == [{"first": "4", "last": "4"}]
        assert "4" not in records
        for key, reason in (("1", "missing_manifest"), ("3", "invalid_manifest")):
            assert records[key]["fileEvidenceReason"] == reason and not records[key]["files"]
        assert records["2"]["offsetEvidence"] == "conflict" and not records["2"]["sources"]
        for row in original["batches"][5:]:
            assert records[row["batchId"]] == row
    print("Verified reordered, duplicate, missing, invalid and conflicting evidence.")


if __name__ == "__main__":
    if not __debug__:
        sys.exit("Enable assertions for the replay test")
    replay(Path(sys.argv[1]), sys.argv[2])
