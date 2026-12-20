#!/usr/bin/env bash
# Run after sbt assembly. Requires GNU time, a JDK, and Python 3.
set -euo pipefail
cd "$(dirname "$0")/.."
root=$(mktemp -d)
trap 'rm -rf -- "$root"' EXIT
jar=target/scala-2.12/spark-streaming-lineage-assembly-0.1.0.jar
echo "batches,partitions,files,progress_bytes,manifest_bytes,report_bytes,run,seconds,rss_kib"
while read -r batches partitions files; do
  dir="$root/$batches-$partitions-$files"
  fixture=(python3 tools/fixture.py "$dir" --batches "$batches" --partitions "$partitions" --files "$files")
  "${fixture[@]}"
  progress=$(stat -c %s "$dir/progress.ndjson")
  manifests=$(find "$dir/metadata" -type f -printf '%s\n' | awk '{sum += $1} END {print sum}')
  for run in 1 2 3; do
    /usr/bin/time -f '%e,%M' -o "$dir/time" \
      java -Xms64m -Xmx512m -XX:ActiveProcessorCount=4 -jar "$jar" analyze \
      "$dir/progress.ndjson" "$dir/checkpoint.json" "$dir/metadata" \
      hdfs://example.test/events > "$dir/report.json"
    "${fixture[@]}" --verify "$dir/report.json" >&2
    echo "$batches,$partitions,$files,$progress,$manifests,$(stat -c %s "$dir/report.json"),$run,$(cat "$dir/time")"
  done
done <<'CASES'
1000 1 1
1000 32 1
1000 1 32
1000 32 32
10000 1 1
CASES
