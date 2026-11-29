# TraceFlow

TraceFlow is a self-hosted observability and incident investigation platform under development. It is designed to correlate distributed traces and logs and produce incident reports linked to the underlying telemetry.

## Architecture and status

See the [architecture](docs/architecture.md), [implementation specification](IMPLEMENTATION.md), and [verification checklist](REMAINING_WORK.md).

## Run locally

Install Go 1.26 or newer, Make, and Docker with the Compose plugin. Local Go checks also need a C compiler with CGO enabled to link DuckDB. CI and the service images use Go 1.26.11. Start Docker, then run from the repository root.

```sh
cp .env.example .env
make smoke
make demo-payment-timeout
```

`make check` verifies Go formatting, runs `go vet`, tests and race detection, builds Go packages, and validates the Compose configuration. `make smoke` builds the services and waits for the query API to become ready. `make test-integration` verifies ingestion, persistence, correlation, analytics, and the HTTP endpoints against the live stack. CI runs these checks on pushes and pull requests.

| Service | Compose network | Local host |
| --- | --- | --- |
| Kafka | `kafka:9092` | `127.0.0.1:19092` |
| PostgreSQL | `postgres:5432` | `127.0.0.1:5432` |
| OTLP gRPC | `ingestor:4317` | `127.0.0.1:4317` |
| Ingestor diagnostics | `ingestor:8081` | `127.0.0.1:8081` |
| Demo gateway | `demo-gateway:8080` | `127.0.0.1:8090` |
| Dashboard | `dashboard:3000` | `127.0.0.1:3000` |
| Query API | `query-api:8080` | `127.0.0.1:8080` |

The host ports bind to loopback. To change them, set `KAFKA_HOST_PORT`, `POSTGRES_HOST_PORT`, `OTLP_GRPC_PORT`, `INGESTOR_HTTP_PORT`, or `QUERY_API_PORT` in `.env`. Tests with custom endpoints accept `TRACEFLOW_INTEGRATION_BROKER`, `TRACEFLOW_INTEGRATION_OTLP`, `TRACEFLOW_INTEGRATION_DIAGNOSTICS`, `TRACEFLOW_INTEGRATION_POSTGRES`, and `TRACEFLOW_INTEGRATION_QUERY_API`. Use HTTP URLs for diagnostics and the API, and a host-facing DSN for PostgreSQL tests. If you change the database name, user, or password, update the Compose-network `POSTGRES_DSN` to match. PostgreSQL applies its initialization settings when the data volume is first created.

`.env.example` contains public local-development defaults. Keep real credentials in your ignored `.env` or your deployment's secret store.

Use `docker compose logs ingestor processor parquet-writer query-api kafka postgres` to inspect startup failures. Run `make down` to stop the services and keep their named data volumes.

## Investigate a demo order

Open the [overview](http://localhost:3000/overview) to see service and error counts. The [incidents page](http://localhost:3000/incidents) lists the latest saved reports. Search for the timeout trace using the ERROR filter, open it, and select **Investigate trace**. The resulting report links each observation to evidence. Use the returned trace ID to identify the order when several demo traces are present.

```sh
make demo-success
make demo-payment-unavailable
make demo-database-failure
make demo-duplicate-event
make demo-worker-crash
make demo-delayed-processing
```

![Investigation for a demo payment timeout](docs/dashboard-investigation.png)

The local timeout baseline completed 10 traces and recorded a 9.15 ms median incident request. See the [measured baseline](docs/benchmarks.md), [benchmark commands](benchmarks/README.md), [incident investigation](docs/ai-investigation.md), and [recovery notes](docs/reliability.md).

## OTLP ingestion

Point a local OTLP/gRPC exporter at `http://127.0.0.1:4317`. The local receiver uses plaintext gRPC. Its HTTP `/healthz` reports process liveness and `/readyz` checks Kafka connectivity. Ingestor logs report signal types, record counts, and publish outcomes. Configure exporters or a collector to remove sensitive attributes and bodies before export.

Each valid record retains its OTLP IDs, nanosecond timestamps, resource and instrumentation scope metadata, and signal-specific fields. Kafka keys use the trace ID, or the service name for logs without a trace. A missing service name uses `unknown_service`. The local Kafka broker creates the telemetry topic on first use with three partitions. On clusters with automatic topic creation disabled, provision `traceflow.telemetry.v1` before exporting.

Span event IDs use the trace ID and span ID. Revisions of the same span share an ID and are published independently. Log event IDs hash normalized source metadata and content using SHA-256. For timestamps, the hash uses the event timestamp when present and the observed timestamp otherwise. Identical records can share an ID, and metadata or content changes can produce a different ID. JSON encodes integer values exactly and represents bytes and non-finite doubles using `bytes_value` and `double_value` objects.

The receiver validates the entire export before submitting records to Kafka. A request can contain up to 4 MiB of OTLP data, 1,024 records, and 8 MiB of encoded telemetry, with a 512 KiB limit per encoded record. Attribute lists, arrays, events, and links have a 128-entry limit, and attribute values have a maximum nesting depth of 16. The ingestor admits eight exports at a time. Its Kafka buffer holds up to 4,096 records or 32 MiB. Publishing allows three retries with backoff within a five-second acknowledgment wait.

Malformed exports return `InvalidArgument`, oversized exports return `ResourceExhausted`, and transient overload or failed Kafka acknowledgments return retryable `Unavailable`. A failed acknowledgment can follow a partial Kafka write, so retrying an export can produce duplicate event IDs.

To verify outage behavior on a test stack, stop Kafka while leaving the ingestor running, then run `make test-outage`. The test expects the ingestor to stay live, become unready, and explicitly reject the export. Run `make up` to restore the stack.

## Trace processing

At startup, the processor applies the versioned SQL migrations in a transaction. It consumes one Kafka record at a time in the `traceflow-trace-processor` group with automatic commits disabled. A valid log is complete for this group after validation. The independent Parquet writer consumes it from Kafka.

Span rows are keyed by trace and span ID. A transaction upserts the full envelope and recomputes the trace summary from its stored spans. The latest Kafka offset wins within a partition. If the same span appears across partitions, the higher partition number is the deterministic tie-breaker. Keep Kafka topic offsets and the PostgreSQL data volume together when resetting a local environment. The summary selects the earliest parentless span as the root and leaves the root empty while it is missing. Nanosecond bounds are retained as integers.

The processor commits an offset after PostgreSQL commits or after Kafka acknowledges an invalid record on `traceflow.telemetry.dlq.v1`. The dead-letter record carries the original bytes in its value and the source topic, partition, offset, key, and error in its headers. Very large malformed payloads include a bounded preview, original size, and SHA-256 digest. Provision both topics explicitly on brokers with automatic creation disabled.

Transient database, dead-letter, and offset-commit failures get up to three attempts each, with a three-second attempt timeout and jittered exponential backoff. If a failure persists, the processor exits with the record uncommitted and Compose restarts it. A crash between the dead-letter acknowledgment and the source commit can produce another dead-letter record with the same source-position key.

Run the crash tests on a disposable local stack. The tests use real Kafka offsets and PostgreSQL rows, kill the worker at controlled points, and restart it in the same consumer group.

```sh
make up
docker compose stop processor
make test-recovery
make up
```

## Trace correlation

The Go correlation engine loads the latest span envelopes for a trace from PostgreSQL. It reconstructs cross-service and same-trace messaging relationships from explicit parent IDs and preserves OTLP links within and across traces. The trace details endpoint uses this engine. Reloading a partial graph incorporates late spans as they become available.

| Graph field | Meaning |
| --- | --- |
| `trace_id`, `status`, `services` | The requested trace, aggregate status, and sorted service names. Status is `ERROR` if any span reports an error, `OK` if at least one span reports success and none reports an error, or `UNSET` otherwise. |
| `spans`, `root_span_ids` | Stored span envelopes with child IDs, ordered by start time and span ID. Roots are spans with no declared parent. |
| `links` | The source span ID and original OTLP link target, including trace ID, span ID, and metadata. `target_in_graph` indicates that the target is present in this trace. Cross-trace targets can be loaded by their own trace ID. |
| `timeline` | Span events ordered by nanosecond timestamp, with their source span IDs. |
| `warnings` | Structured warnings for missing parents, missing same-trace link targets, and parent cycles. One child edge per cycle is omitted from traversal, while the recorded parent ID remains in the span. |

## Parquet and DuckDB

The `parquet-writer` service uses the independent `traceflow-parquet-writer` consumer group. Compose mounts its persistent `parquet-data` volume at `/data/telemetry`. A writer started outside Compose uses `PARQUET_DATA_DIR` or defaults to `./data/telemetry`. Run one writer per data directory and use the same PostgreSQL catalog and data volume when restarting or restoring it.

The writer batches up to 16 records, flushes one second after the first record, and stops collecting when the raw batch reaches 8 MiB. Kafka responses and decompressed record batches are each capped at 4 MiB. Files partition by signal, UTC date, and sanitized service name. Logs use their observed timestamp when the event timestamp is absent. A log with neither timestamp falls in the Unix epoch partition.

Each batch claims event IDs and registers completed files in one PostgreSQL transaction. The writer syncs each temporary file, renames it atomically, and syncs the directory before registering the file. It commits Kafka offsets only after the transaction succeeds. The first durable copy of each event ID stays in the analytical store, including when a revised span arrives with the same ID. Trace details in PostgreSQL continue to use the processor's revision policy.

On startup, recovery waits for in-flight catalog transactions, checks that registered files exist, and removes abandoned temporary files and unregistered Parquet files. Keep the Kafka offsets, PostgreSQL manifest and event checkpoints, and Parquet volume together when resetting local data. Back up the catalog and Parquet volume together.

The Go DuckDB engine exposes error counts, p50/p95/p99 latencies, trace logs, incident windows, and service timelines. Queries use half-open nanosecond time windows and read only registered paths. The engine runs up to two queries concurrently with a five-second timeout. Queries that overlap more than 512 files require a narrower window. Timeline results accept a limit of up to 1,000 rows. The integration tests exercise all five queries against files written from Kafka records.

## Query API

The API serves JSON on `http://127.0.0.1:8080` by default. Its [OpenAPI document](internal/query/openapi.json) is also available at `GET /openapi.json`.

| Endpoint | Response |
| --- | --- |
| `GET /healthz`, `GET /readyz` | HTTP liveness and PostgreSQL/DuckDB readiness. |
| `GET /api/v1/traces` | Trace search by service, aggregate status, start-time window, and minimum duration. |
| `GET /api/v1/traces/{trace_id}` | Trace metadata, span graph, timeline, async links, and correlation warnings. |
| `GET /api/v1/traces/{trace_id}/logs` | Archived logs ordered by timestamp and event ID. Each omitted window bound uses the corresponding trace bound padded by five minutes. Archived logs can lag spans. |
| `GET /api/v1/services` | Distinct service names from stored spans. |
| `GET /api/v1/services/{service}/summary` | Request and error counts, error rate, p50/p95/p99 latency, and up to ten recent failed traces. |

```sh
curl 'http://127.0.0.1:8080/api/v1/traces?service=payment&status=ERROR&limit=20'
```

List endpoints default to 50 results and accept up to 100. Send `next_cursor` back as `cursor` with the same filters. Window bounds use RFC3339 timestamps with an inclusive start and exclusive end. Responses represent nanosecond timestamps as JSON integers. A service summary defaults to the last hour and counts each trace once for that service, based on spans that start in the selected window. Any failed selected span marks the request failed. URL-encode service names in path segments.

Data requests have a six-second deadline and a bounded concurrency limit. Trace details are limited to 1,000 spans and 8 MiB of span envelopes. Log pages have an 8 MiB envelope budget. Errors use the `error.code` and `error.message` fields. Adjust the time window or page size if a query hits a scan or result limit.

Set `QUERY_API_ALLOWED_ORIGINS` to a comma-separated list of exact browser origins. Compose defaults to the two loopback dashboard origins on port 3000. An empty value disables cross-origin browser access. The API mounts the Parquet data volume read-only.

## Verification

Milestone 1 passed local formatting, vet, unit and race tests, and the Go build. The Docker Compose smoke test and real Kafka integration tests passed. The live outage test confirmed that the ingestor stayed live, reported itself unready, and returned `Unavailable` while Kafka was stopped. Exports succeeded again after Kafka restarted without an ingestor restart.

Milestone 2 passed local build, race checks, and integration tests. The recovery tests verified replay after a worker kill between the PostgreSQL commit and Kafka commit, and after a kill before dead-letter publication. A blocked PostgreSQL transaction exhausted its retries with no offset advance. A separate Compose check verified automatic recovery after PostgreSQL stopped and restarted. These checks used single-node Kafka and PostgreSQL services.

Milestone 3 passed local build and race checks, the live OTLP-to-PostgreSQL correlation test, and the processor crash-recovery and Kafka outage regressions. The correlation test observes a partial graph, then verifies that late spans resolve its warnings while same-trace and cross-trace Kafka links remain visible.

Milestone 4 passed local build and race checks, the Compose smoke test, all five DuckDB integration queries, and replay recovery. The tests kill the writer after file rename and again after manifest commit, before the Kafka offset commit. They verify that abandoned files are removed, registered files survive, and a duplicate at a new offset leaves query counts unchanged. The writer's Compose volume also retained files when its container was recreated. Host power loss was outside these process-level tests.

Milestone 5 passed local formatting, build, unit and race checks, Compose startup, live HTTP integration tests, storage recovery tests, and the Kafka outage regression. The OpenAPI document passed schema validation, and representative live responses matched its response types.

Milestones 6–9 passed local formatting, vet, Go unit and race tests, build and Compose validation. A clean Compose project passed the ingestion, query, seven demo, and processor and Parquet recovery tests. The PostgreSQL readiness and Kafka export checks passed during injected outages. Chromium verified a real payment-timeout investigation and keyboard navigation to a cited evidence item.

Run live checks against the started stack with `make test-integration` and `make test-demo`. For the browser test, run `npm ci`, `npx playwright install chromium`, and `npm run test:e2e` in `dashboard`.
