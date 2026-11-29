# Local demo baseline

The baseline ran on November 24, 2026 IST on an Apple M4 Max with 14 logical CPUs and 36 GiB RAM. Docker reported 8 CPUs and approximately 15.6 GiB available. The test stack used one Kafka broker, three partitions per default topic, PostgreSQL, Parquet, DuckDB, and the deterministic investigator. The two runs sent ten orders each to the same local stack.

| Scenario | Workers | Complete traces | Spans | Trace visible p50 / p95 | Log query p50 / p95 | Incident p50 / p95 |
| --- | ---: | ---: | ---: | --- | --- | --- |
| Payment timeout | 1 | 10 | 60 | 1183.20 / 1389.47 ms | 8.52 / 36.63 ms | 9.15 / 17.14 ms |
| Success | 2 | 10 | 90 | 328.57 / 427.12 ms | 11.59 / 28.98 ms | 12.16 / 22.91 ms |

See the [timeout output](../benchmarks/results/local-timeout.json), [success output](../benchmarks/results/local-success.json), and [reproduction commands](../benchmarks/README.md). Trace visibility includes order processing, telemetry batching, persistence, and polling. These samples describe a local deployment. They leave sustained ingest capacity, consumer lag, CPU and memory profiles, Parquet write throughput, and the multi-configuration benchmark matrix unmeasured.

## November 29 sustained demo run

Four closed-loop cells ran for 60 seconds each on the local Compose stack. Each client placed an order, polled until its trace and logs were available, then requested an investigation. Requests per second below count that entire workflow.

| Scenario | Concurrent clients | Completed workflows | Workflows/s | Incident p95 (ms) |
| --- | ---: | ---: | ---: | ---: |
| payment-timeout | 1 | 49 | 0.80 | 9.67 |
| payment-timeout | 4 | 269 | 4.45 | 7.38 |
| success | 1 | 53 | 0.87 | 6.27 |
| success | 4 | 642 | 10.65 | 8.24 |

The accompanying resource sample observed 45.64 newly registered Parquet records per second across 46.8 seconds. Per-container CPU and memory snapshots and group lag are in the [raw results](../benchmarks/results/2026-11-29). The host also performed development work during the run. These measurements cover a single broker and two client concurrency levels. They do not measure peak ingest capacity or a multi-node deployment.

The first four-client attempt reached the manifest scan limit. The completed runs used per-file trace IDs to prune unrelated files. Existing files are indexed in restartable batches.
