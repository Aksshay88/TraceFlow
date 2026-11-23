# TraceFlow

TraceFlow is a self-hosted observability and incident investigation platform under development. It is designed to correlate distributed traces and logs and produce incident reports linked to the underlying telemetry.

## Implementation progress

Milestone 0 established the Go monorepo and local Kafka and PostgreSQL infrastructure. Milestone 1 adds an OTLP gRPC ingestor for traces and logs, with versioned JSON envelopes on the `traceflow.telemetry.v1` Kafka topic.

The [implementation specification](IMPLEMENTATION.md) defines the planned data flow from OpenTelemetry through Kafka to trace and analytical storage, the Query API, the dashboard, and the investigator. Milestone 2 covers reliable Kafka consumption, PostgreSQL persistence, and dead-letter handling.

## Run locally

Install Go 1.26 or newer, Make, and Docker with the Compose plugin. CI and the ingestor image use Go 1.26.11. Start Docker, then run from the repository root.

```sh
cp .env.example .env
make check
make smoke
make test-integration
```

`make check` verifies Go formatting, runs `go vet`, tests and race detection, builds Go packages, and validates the Compose configuration. `make smoke` builds the ingestor image, starts the stack, and waits for all services to become healthy. `make test-integration` exports spans and logs through the running ingestor and reads the resulting records from Kafka. CI runs these checks on pushes and pull requests.

| Service | Compose network | Local host |
| --- | --- | --- |
| Kafka | `kafka:9092` | `127.0.0.1:19092` |
| PostgreSQL | `postgres:5432` | `127.0.0.1:5432` |
| OTLP gRPC | `ingestor:4317` | `127.0.0.1:4317` |
| Ingestor diagnostics | `ingestor:8081` | `127.0.0.1:8081` |

The host ports bind to loopback. To change them, set `KAFKA_HOST_PORT`, `POSTGRES_HOST_PORT`, `OTLP_GRPC_PORT`, or `INGESTOR_HTTP_PORT` in `.env`. Tests with custom ports accept `TRACEFLOW_INTEGRATION_BROKER`, `TRACEFLOW_INTEGRATION_OTLP`, and `TRACEFLOW_INTEGRATION_DIAGNOSTICS`. Set the diagnostics address as an HTTP URL. If you change the database name, user, or password, update `POSTGRES_DSN` to match. PostgreSQL applies its initialization settings when the data volume is first created.

`.env.example` contains public local-development defaults. Keep real credentials in your ignored `.env` or your deployment's secret store.

Use `docker compose logs ingestor kafka postgres` to inspect startup failures. Run `make down` to stop the services and keep their named data volumes.

## OTLP ingestion

Point a local OTLP/gRPC exporter at `http://127.0.0.1:4317`. The local receiver uses plaintext gRPC. Its HTTP `/healthz` reports process liveness and `/readyz` checks Kafka connectivity. Ingestor logs report signal types, record counts, and publish outcomes. Configure exporters or a collector to remove sensitive attributes and bodies before export.

Each valid record retains its OTLP IDs, nanosecond timestamps, resource and instrumentation scope metadata, and signal-specific fields. Kafka keys use the trace ID, or the service name for logs without a trace. A missing service name uses `unknown_service`. The local Kafka broker creates the telemetry topic on first use with three partitions. On clusters with automatic topic creation disabled, provision `traceflow.telemetry.v1` before exporting.

Span event IDs use the trace ID and span ID. Revisions of the same span share an ID and are published independently. Log event IDs hash normalized source metadata and content using SHA-256. For timestamps, the hash uses the event timestamp when present and the observed timestamp otherwise. Identical records can share an ID, and metadata or content changes can produce a different ID. JSON encodes integer values exactly and represents bytes and non-finite doubles using `bytes_value` and `double_value` objects.

The receiver validates the entire export before submitting records to Kafka. A request can contain up to 4 MiB of OTLP data, 1,024 records, and 8 MiB of encoded telemetry, with a 512 KiB limit per encoded record. Attribute lists, arrays, events, and links have a 128-entry limit, and attribute values have a maximum nesting depth of 16. The ingestor admits eight exports at a time. Its Kafka buffer holds up to 4,096 records or 32 MiB. Publishing allows three retries with backoff within a five-second acknowledgment wait.

Malformed records return `InvalidArgument`, oversized exports return `ResourceExhausted`, and transient overload or failed Kafka acknowledgments return retryable `Unavailable`. A failed acknowledgment can follow a partial Kafka write, so retrying an export can produce duplicate event IDs. Persistence and replay deduplication are part of Milestone 2.

To verify outage behavior on a test stack, stop Kafka while leaving the ingestor running, then run `make test-outage`. The test expects the ingestor to stay live, become unready, and explicitly reject the export. Run `make up` to restore the stack.

## Verification

Milestone 1 passed local formatting, vet, unit and race tests, and the Go build. The Docker Compose smoke test and real Kafka integration tests passed. The live outage test confirmed that the ingestor stayed live, reported itself unready, and returned `Unavailable` while Kafka was stopped. Exports succeeded again after Kafka restarted without an ingestor restart.

Hosted GitHub Actions execution remains unverified until the repository is published to GitHub.
