"""Create deterministic inputs without a live Spark deployment."""
import argparse
import json
from pathlib import Path


QUERY = "00000000-0000-0000-0000-000000000001"
RUN = "00000000-0000-0000-0000-000000000002"
SINK = "hdfs://example.test/events"


def file_paths(batch, files):
    for index in range(files):
        suffix = f"-{index:06}" if files > 1 else ""
        yield f"{SINK}/part-{batch:06}{suffix}.parquet"


def generate(root, batches, partitions=1, files=1):
    metadata = root / "metadata"
    metadata.mkdir(parents=True, exist_ok=True)
    (root / "checkpoint.json").write_text(json.dumps({"id": QUERY}), encoding="utf-8")
    with (root / "progress.ndjson").open("w", encoding="utf-8") as progress:
        for i in range(batches):
            progress.write(json.dumps({
                "id": QUERY, "runId": RUN, "batchId": i, "numInputRows": 10 * partitions,
                "sink": {"description": f"FileSink[{SINK}]"},
                "sources": [{"description": "KafkaV2[Subscribe[events]]",
                             "startOffset": {"events": {str(p): 10 * i for p in range(partitions)}},
                             "endOffset": {"events": {str(p): 10 * (i + 1) for p in range(partitions)}}}]
            }) + "\n")
            with (metadata / str(i)).open("w", encoding="utf-8") as manifest:
                print("v1", file=manifest)
                for path in file_paths(i, files):
                    print(json.dumps(dict(path=path, action="add", isDir=False)), file=manifest)


def verify(report, batches, partitions=1, files=1):
    if not __debug__:
        raise RuntimeError("Enable assertions to verify a report")
    data = json.loads(report.read_text(encoding="utf-8"))
    records = data["batches"]
    assert len(records) == batches and data["unobservedBatchRanges"] == []
    for i, batch in enumerate(records):
        assert batch["batchId"] == str(i)
        assert batch["fileEvidence"] == "verified"
        assert batch["offsetEvidence"] == "observed"
        assert batch["files"] == list(file_paths(i, files))
        assert len(batch["sources"]) == partitions
        for p, item in enumerate(batch["sources"]):
            assert item == dict(sourceIndex=0, topic="events", partition=p,
                                startInclusive=str(10 * i), endExclusive=str(10 * (i + 1)))
    print(f"Verified {batches} batches, {batches * partitions} ranges, {batches * files} paths.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("workspace", type=Path)
    parser.add_argument("--batches", type=int, default=3)
    parser.add_argument("--partitions", type=int, default=1)
    parser.add_argument("--files", type=int, default=1)
    parser.add_argument("--verify", type=Path)
    args = parser.parse_args()
    if min(args.batches, args.partitions, args.files) < 1:
        parser.error("counts must be positive")
    if args.verify:
        verify(args.verify, args.batches, args.partitions, args.files)
    else:
        generate(args.workspace, args.batches, args.partitions, args.files)


if __name__ == "__main__":
    main()
