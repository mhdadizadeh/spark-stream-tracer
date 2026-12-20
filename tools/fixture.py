"""Create deterministic inputs without a live Spark deployment."""
import argparse
import json
from pathlib import Path


QUERY = "00000000-0000-0000-0000-000000000001"
RUN = "00000000-0000-0000-0000-000000000002"
SINK = "hdfs://example.test/events"


def generate(root, batches):
    metadata = root / "metadata"
    metadata.mkdir(parents=True, exist_ok=True)
    (root / "checkpoint.json").write_text(json.dumps({"id": QUERY}), encoding="utf-8")
    with (root / "progress.ndjson").open("w", encoding="utf-8") as progress:
        for i in range(batches):
            progress.write(json.dumps({
                "id": QUERY, "runId": RUN, "batchId": i, "numInputRows": 10,
                "sink": {"description": f"FileSink[{SINK}]"},
                "sources": [{"description": "KafkaV2[Subscribe[events]]",
                             "startOffset": {"events": {"0": 10 * i}},
                             "endOffset": {"events": {"0": 10 * (i + 1)}}}]
            }) + "\n")
            (metadata / str(i)).write_text("v1\n" + json.dumps({
                "path": f"{SINK}/part-{i:06}.parquet", "action": "add", "isDir": False
            }) + "\n", encoding="utf-8")


def verify(report, batches):
    records = json.loads(report.read_text(encoding="utf-8"))["batches"]
    assert len(records) == batches
    for i, batch in enumerate(records):
        assert batch["batchId"] == str(i)
        assert batch["fileEvidence"] == "verified"
        assert batch["files"] == [f"{SINK}/part-{i:06}.parquet"]
        assert batch["sources"][0]["startInclusive"] == str(10 * i)
        assert batch["sources"][0]["endExclusive"] == str(10 * (i + 1))
    print(f"Verified {batches} batches against synthetic ground truth.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("workspace", type=Path)
    parser.add_argument("--batches", type=int, default=3)
    parser.add_argument("--verify", type=Path)
    args = parser.parse_args()
    if args.batches < 1:
        parser.error("--batches must be positive")
    if args.verify:
        verify(args.verify, args.batches)
    else:
        generate(args.workspace, args.batches)


if __name__ == "__main__":
    main()
