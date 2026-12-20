# Contributing

Run `sbt test assembly` before opening a PR. Include a regression test when
changing parsing, evidence or recovery behavior. Use generated fixtures in
examples, issue reports and patches. Include the Spark version, capture shape
and the expected report for interoperability fixes. Discuss new integrations
with a concrete use case and reproduction first.

Run the lightweight Python suites alongside the Scala tests.

```sh
python3 -m unittest discover -s lab
python3 -m unittest discover -s tools
```

For capture or recovery changes, repeat the [integration lab](lab/README.md)
and include the Spark version, number of batches and coverage of compacted
manifests. Keep raw captures, logs and local installation paths private.
