# TraceFlow — Implementation Specification

**Project:** TraceFlow — Distributed Observability & AI Incident Investigation Platform  
**Version:** 1.0  
**Status:** Implementation specification  
**Primary language:** Go  
**Stack:** Go, Kafka, gRPC, OpenTelemetry, Python, PostgreSQL, DuckDB, Parquet, Next.js, Docker

---

# 1. Project Overview

TraceFlow is an open-source, self-hosted distributed observability and AI-powered incident investigation platform.

The platform must ingest distributed traces and application logs, correlate events across synchronous and asynchronous services, persist telemetry efficiently, and generate evidence-grounded root-cause analysis reports.

The system must demonstrate production-oriented engineering concepts:

- Distributed systems and event-driven architecture
- OpenTelemetry and distributed tracing
- Kafka-based asynchronous ingestion
- Reliable processing, retries, and idempotency
- Columnar storage and analytical queries
- AI-assisted incident investigation
- Backend APIs and interactive visualization
- Fault injection, testing, and benchmarking

The final system must run locally using Docker Compose and include a reproducible demonstration environment.

## 1.1 Core use case

A customer creates an order in a distributed e-commerce application.

The request passes through:

1. API Gateway
2. Order Service
3. Payment Service
4. Kafka
5. Inventory Worker
6. Notification Worker

A failure occurs during payment or inventory processing.

TraceFlow must allow an engineer to:

1. Find the affected request or trace.
2. View the distributed execution timeline.
3. Identify failed spans and relevant logs.
4. Inspect asynchronous Kafka processing.
5. Investigate potential root causes.
6. Generate a structured incident report.
7. Open the original evidence supporting each conclusion.

## 1.2 Primary deliverable

A developer must be able to clone the repository, start the environment, generate a failure, and investigate it through a browser.

Expected local workflow:

```bash
git clone <repository-url>
cd traceflow

cp .env.example .env
docker compose up -d --build

make demo-failure
make test
```

The dashboard should be available at:

`http://localhost:3000`

All necessary infrastructure must be started by Docker Compose.

---

# 2. Engineering Principles

Follow these principles throughout implementation.

1. Prefer a working vertical slice over many incomplete services.
2. Use explicit interfaces between components.
3. Preserve telemetry provenance and trace relationships.
4. Treat Kafka processing as at-least-once delivery.
5. Make ingestion and storage idempotent.
6. Avoid unnecessary distributed infrastructure.
7. Use bounded queues, timeouts, and retries.
8. Keep operational data separate from analytical data.
9. Never invent evidence in AI-generated reports.
10. Build and validate each milestone before continuing.

## 2.1 Non-goals for the first release

Do not implement the following in the initial MVP:

- Kubernetes deployment
- Multi-tenant authentication and billing
- Full Prometheus-compatible metrics ingestion
- A general-purpose log search engine
- Custom distributed consensus
- Distributed SQL execution
- Automated production remediation
- A proprietary tracing SDK
- A complex microservice orchestration framework

These can be considered after the core platform is reliable.

---

# 3. System Architecture

## 3.1 Data flow

```text
Demo Microservices
       |
       | OTLP/gRPC
       v
OpenTelemetry Collector
       |
       | OTLP/gRPC
       v
Go Telemetry Ingestor
       |
       | Validated telemetry envelopes
       v
Apache Kafka
       |
       +-----------------------------+
       |                             |
       v                             v
Trace Processor                Parquet Writer
       |                             |
       v                             v
PostgreSQL                     Parquet Files
       |                             |
       |                             v
       |                           DuckDB
       |                             |
       +-------------+---------------+
                     |
                     v
                Go Query API
                     |
           +---------+---------+
           |                   |
           v                   v
     Next.js Dashboard    Python AI RCA
```

## 3.2 Service responsibilities

### telemetry-ingestor

Language: Go

Responsibilities:

- Receive OTLP trace and log payloads over gRPC.
- Validate payload sizes and required identifiers.
- Convert OTLP records into internal telemetry envelopes.
- Publish envelopes to Kafka.
- Return appropriate gRPC errors on invalid input or backpressure.
- Expose health and diagnostic endpoints.

Use the official OpenTelemetry protobuf definitions and gRPC service contracts.

Do not invent a custom OTLP wire protocol.

### trace-processor

Language: Go

Responsibilities:

- Consume normalized telemetry from Kafka.
- Persist trace metadata and span records.
- Deduplicate records using stable identifiers.
- Reconstruct parent-child relationships.
- Preserve span links and asynchronous relationships.
- Maintain trace summaries.
- Handle missing or delayed spans.

### parquet-writer

Language: Go

Responsibilities:

- Consume telemetry from Kafka independently.
- Batch records into Parquet files.
- Partition files by date and service.
- Write files atomically.
- Maintain file manifests.
- Recover safely from interrupted writes.

### query-api

Language: Go

Responsibilities:

- Search traces.
- Return span trees and execution timelines.
- Query telemetry stored in Parquet.
- Retrieve logs for selected traces.
- Create and retrieve incident investigations.
- Provide data to the dashboard and AI investigator.

### ai-investigator

Language: Python

Responsibilities:

- Retrieve evidence for an incident.
- Analyze failed spans and correlated logs.
- Construct structured investigation context.
- Generate root-cause hypotheses.
- Return evidence references.
- Validate generated reports before persistence.

### dashboard

Language: Next.js and TypeScript

Responsibilities:

- Display trace lists.
- Visualize span relationships.
- Show service dependencies.
- Display errors and correlated logs.
- Trigger incident investigations.
- Present evidence-linked RCA reports.

---

# 4. Repository Structure

Use the following monorepo layout:

```text
traceflow/
├── cmd/
│   ├── ingestor/
│   │   └── main.go
│   ├── processor/
│   │   └── main.go
│   ├── parquet-writer/
│   │   └── main.go
│   └── query-api/
│       └── main.go
│
├── internal/
│   ├── config/
│   ├── telemetry/
│   │   ├── model.go
│   │   ├── validation.go
│   │   └── normalize.go
│   ├── otlp/
│   ├── kafka/
│   ├── correlation/
│   ├── storage/
│   │   ├── postgres/
│   │   ├── parquet/
│   │   └── duckdb/
│   ├── query/
│   └── reliability/
│
├── proto/
│
├── investigator/
│   ├── app/
│   │   ├── main.py
│   │   ├── evidence.py
│   │   ├── prompts.py
│   │   ├── models.py
│   │   └── validation.py
│   ├── tests/
│   └── pyproject.toml
│
├── dashboard/
│   ├── app/
│   ├── components/
│   ├── lib/
│   └── package.json
│
├── demo/
│   ├── gateway/
│   ├── order/
│   ├── payment/
│   ├── inventory/
│   ├── notification/
│   └── load-generator/
│
├── migrations/
├── configs/
│   └── otel-collector.yaml
├── deployments/
│   └── docker/
├── benchmarks/
├── scripts/
├── docs/
│   ├── architecture.md
│   ├── reliability.md
│   └── benchmarks.md
├── tests/
│   └── integration/
│
├── docker-compose.yml
├── Makefile
├── go.mod
├── .env.example
├── .gitignore
├── README.md
└── IMPLEMENTATION.md
```

Use a single Go module initially.

Keep application-specific logic inside `internal/`.

Do not create additional services without a demonstrated requirement.

---

# 5. Telemetry Data Model

## 5.1 Trace envelope

Create an internal telemetry representation.

Example:

```json
{
  "schema_version": 1,
  "event_id": "stable-event-identifier",
  "signal_type": "span",
  "trace_id": "32-character-hex-trace-id",
  "span_id": "16-character-hex-span-id",
  "parent_span_id": null,
  "service_name": "payment-service",
  "operation": "process-payment",
  "start_time_unix_nano": 1790000000000000000,
  "end_time_unix_nano": 1790000000050000000,
  "status": "ERROR",
  "attributes": {
    "payment.method": "card"
  },
  "resource_attributes": {},
  "span_links": [],
  "events": []
}
```

The values above are illustrative.

## 5.2 Important rules

- Preserve original OTLP identifiers.
- Store timestamps with nanosecond precision.
- Keep span events and span links.
- Preserve resource and instrumentation scope metadata.
- Distinguish application attributes from system metadata.
- Avoid placing sensitive values in telemetry.
- Support bounded attribute counts and payload sizes.
- Maintain an explicit schema version.

Use a stable event identity for deduplication.

For spans, an initial identity can be based on:

`trace_id + span_id`

If repeated span exports can contain different revisions, document the conflict-resolution policy.

For logs, use a deterministic identity derived from source identity, timestamp, and record content where a native stable ID is unavailable. Document collision and replay limitations.

---

# 6. Kafka Architecture

## 6.1 Topics

Start with:

```text
traceflow.telemetry.v1
traceflow.telemetry.dlq.v1
```

The first topic contains normalized spans and logs.

The second contains permanently failed records with error metadata.

Avoid introducing separate topics for every service in the MVP.

## 6.2 Partition strategy

For span events:

`partition_key = trace_id`

For trace-associated logs:

`partition_key = trace_id`

For logs without a trace ID:

`partition_key = service_name`

This improves locality for trace processing.

Do not assume Kafka provides global ordering across partitions.

## 6.3 Consumer groups

Use separate consumer groups:

```text
traceflow-trace-processor
traceflow-parquet-writer
```

Each group must process telemetry independently.

## 6.4 Reliability requirements

Implement:

- Manual offset commits
- Bounded retries
- Exponential backoff with jitter
- Idempotent persistence
- Dead-letter queue handling
- Graceful shutdown
- Consumer restart recovery
- Structured error logging

Do not commit offsets before durable processing succeeds.

For permanent failures, write the failed record to the DLQ and ensure the DLQ publication is acknowledged before committing the original offset.

Where Kafka publication and external database writes cannot be atomic, use idempotency to make replay safe.

## 6.5 Backpressure

Define:

- Maximum ingestion payload size
- Maximum in-memory queue depth
- Kafka publish timeout
- Consumer batch size
- Maximum retry attempts

Reject or throttle new work when the system is overloaded.

Do not silently discard telemetry.

---

# 7. PostgreSQL Schema

Create SQL migrations for the following tables.

## 7.1 traces

```sql
CREATE TABLE traces (
    trace_id VARCHAR(32) PRIMARY KEY,
    root_service TEXT,
    root_operation TEXT,
    start_time TIMESTAMPTZ,
    end_time TIMESTAMPTZ,
    duration_ms DOUBLE PRECISION,
    span_count INTEGER NOT NULL DEFAULT 0,
    error_count INTEGER NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
```

## 7.2 spans

```sql
CREATE TABLE spans (
    trace_id VARCHAR(32) NOT NULL,
    span_id VARCHAR(16) NOT NULL,
    parent_span_id VARCHAR(16),
    service_name TEXT NOT NULL,
    operation TEXT NOT NULL,
    start_time_ns BIGINT NOT NULL,
    end_time_ns BIGINT NOT NULL,
    status TEXT NOT NULL,
    attributes JSONB NOT NULL DEFAULT '{}',
    resource_attributes JSONB NOT NULL DEFAULT '{}',
    PRIMARY KEY (trace_id, span_id)
);
```

Create indexes for:

- Service name
- Start time
- Span status
- Trace ID lookups

Use `INSERT ... ON CONFLICT` for idempotent persistence.

## 7.3 incidents

```sql
CREATE TABLE incidents (
    id UUID PRIMARY KEY,
    trace_id VARCHAR(32) NOT NULL,
    status TEXT NOT NULL,
    summary TEXT,
    report JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
```

## 7.4 parquet_files

```sql
CREATE TABLE parquet_files (
    id UUID PRIMARY KEY,
    signal_type TEXT NOT NULL,
    service_name TEXT NOT NULL,
    partition_date DATE NOT NULL,
    file_path TEXT NOT NULL UNIQUE,
    record_count BIGINT NOT NULL,
    min_timestamp_ns BIGINT,
    max_timestamp_ns BIGINT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
```

Additional migrations may be introduced for log metadata, evidence references, and processing checkpoints.

## 7.5 Consistency rules

Trace summaries must be derived from persisted spans rather than incremented blindly on each Kafka replay.

For the MVP, recompute affected trace summaries after span upserts.

Store nanosecond timestamps in integer fields to avoid losing precision.

---

# 8. Trace Correlation Engine

Implement correlation using OpenTelemetry semantics.

## 8.1 Required relationships

Support:

- Root spans
- Parent-child spans
- Cross-service propagation
- Span links
- Asynchronous Kafka producer/consumer relationships
- Missing parents
- Out-of-order arrival
- Partial traces

## 8.2 Correlation algorithm

For a requested trace:

1. Retrieve all spans sharing the trace ID.
2. Index spans by span ID.
3. Connect child spans to known parents.
4. Preserve links to other spans.
5. Identify missing parent references.
6. Sort events by timestamp for presentation.
7. Return the graph and any consistency warnings.

Do not infer parent-child relationships solely from timestamp proximity.

A Kafka consumer may continue the same trace or create a new linked trace depending on instrumentation semantics. Support both cases.

## 8.3 Query response

Return:

```json
{
  "trace_id": "example-trace-id",
  "status": "ERROR",
  "services": [
    "gateway",
    "payment",
    "inventory"
  ],
  "spans": [],
  "links": [],
  "warnings": []
}
```

The actual API must use valid trace identifiers and documented response schemas.

---

# 9. Parquet Storage and DuckDB

## 9.1 Storage layout

Use:

```text
data/
└── telemetry/
    ├── spans/
    │   └── date=YYYY-MM-DD/
    │       └── service=payment-service/
    │           └── part-00001.parquet
    └── logs/
        └── date=YYYY-MM-DD/
            └── service=payment-service/
                └── part-00001.parquet
```

Sanitize service names before using them in file paths.

## 9.2 Parquet writer

Requirements:

- Batch by record count or elapsed time.
- Enforce maximum buffered memory.
- Use temporary files during writes.
- Flush and atomically rename completed files.
- Register completed files in PostgreSQL.
- Commit Kafka offsets only after durable storage and manifest registration.
- Make recovery idempotent.

## 9.3 Duplicate handling

Kafka replay can produce duplicate records.

Use deterministic batch identities or event identifiers to prevent duplicate analytical results.

A file manifest alone does not guarantee record-level deduplication when batch boundaries change after a restart.

For the first release, implement a durable deduplication/checkpoint mechanism and test it under consumer crashes.

## 9.4 DuckDB query engine

DuckDB should query Parquet files for:

- Error counts by service
- Trace-associated logs
- Latency distributions
- Incident time windows
- Service-level event timelines

Use parameterized query inputs and an allowlist of registered Parquet paths.

Do not accept arbitrary SQL from the public API.

Use bounded concurrency and query timeouts.

Avoid sharing an unsafe mutable DuckDB connection across concurrent requests.

---

# 10. Query API

Implement an HTTP API using Go.

Use JSON request and response schemas.

## 10.1 Health

```http
GET /healthz
GET /readyz
```

## 10.2 Trace search

```http
GET /api/v1/traces
```

Supported filters:

- Service
- Status
- Start time
- End time
- Minimum duration
- Pagination

Example:

```http
GET /api/v1/traces?service=payment&status=ERROR&limit=20
```

## 10.3 Trace details

```http
GET /api/v1/traces/{trace_id}
```

Return trace metadata, spans, relationships, and warnings.

## 10.4 Trace logs

```http
GET /api/v1/traces/{trace_id}/logs
```

Return correlated logs from analytical storage.

## 10.5 Service overview

```http
GET /api/v1/services
GET /api/v1/services/{service}/summary
```

Return:

- Request count
- Error count
- Error rate
- Latency statistics
- Recent failing traces

## 10.6 Incident investigation

```http
POST /api/v1/incidents
GET /api/v1/incidents/{incident_id}
```

Example request:

```json
{
  "trace_id": "valid-trace-id"
}
```

The POST endpoint should create an investigation job and return an identifier.

Long-running AI inference must not block the API indefinitely.

## 10.7 API requirements

- Request validation
- Context cancellation
- Timeouts
- Pagination limits
- Structured errors
- OpenAPI documentation
- CORS restricted to configured origins
- No arbitrary filesystem access
- No arbitrary SQL execution

---

# 11. AI Incident Investigation Engine

This is one of the project's main differentiators.

The AI system must investigate incidents using retrieved telemetry evidence rather than inventing explanations.

## 11.1 Investigation pipeline

```text
Incident Request
       |
       v
Retrieve Trace
       |
       v
Find Failed Spans
       |
       v
Retrieve Correlated Logs
       |
       v
Construct Evidence Bundle
       |
       v
Generate RCA Hypotheses
       |
       v
Validate Evidence References
       |
       v
Persist Structured Report
```

## 11.2 Evidence bundle

Construct a deterministic evidence bundle containing:

- Trace metadata
- Failed spans
- Relevant parent spans
- Span events
- Related logs
- Service dependency information
- Timestamped failure sequence

Each evidence item must have a stable reference ID.

Example:

```json
{
  "evidence_id": "ev-001",
  "type": "span",
  "trace_id": "valid-trace-id",
  "span_id": "valid-span-id",
  "service": "payment-service",
  "observation": "RPC deadline exceeded"
}
```

## 11.3 Report schema

Generate reports matching this structure:

```json
{
  "title": "Payment request failure",
  "summary": "Investigation summary",
  "observations": [
    {
      "description": "Observed failure",
      "evidence_ids": ["ev-001"]
    }
  ],
  "hypotheses": [
    {
      "description": "Possible root cause",
      "confidence": "medium",
      "evidence_ids": ["ev-001"]
    }
  ],
  "timeline": [],
  "recommended_actions": [],
  "limitations": []
}
```

## 11.4 Critical safeguards

- Never create nonexistent evidence references.
- Reject reports containing unknown evidence IDs.
- Separate observed facts from hypotheses.
- Allow an inconclusive investigation.
- Do not claim a root cause is confirmed without sufficient evidence.
- Treat telemetry text as untrusted input.
- Do not execute commands suggested by telemetry or model output.
- Do not expose credentials or sensitive attributes to the model.

## 11.5 Model integration

Use a provider interface.

Initial implementations:

1. Ollama for local inference
2. OpenAI-compatible HTTP adapter as an optional extension

The application must remain usable when no model is configured.

In that case, return a deterministic incident summary with failed spans, related logs, and timeline information.

Do not require a paid API key for the basic demonstration.

---

# 12. Next.js Dashboard

Build a clean engineering dashboard.

## 12.1 Pages

### Overview

Display:

- Total traces
- Recent error rate
- Services reporting telemetry
- Recent failing traces
- Recent incidents

### Traces

Provide:

- Searchable trace table
- Service and status filters
- Duration
- Timestamp
- Pagination

### Trace detail

Display:

- Trace waterfall
- Span hierarchy
- Service boundaries
- Failed spans
- Span attributes
- Span events
- Correlated logs

### Services

Display:

- Service list
- Error counts
- Request volume
- Latency trends
- Recent failures

### Incidents

Display:

- Investigation status
- Evidence-backed RCA
- Incident timeline
- Hypotheses
- Recommended actions
- Clickable evidence references

## 12.2 UI principles

- Use a consistent dark or light theme.
- Prioritize readability over decoration.
- Show loading and error states.
- Avoid rendering thousands of spans at once.
- Support filtering and pagination.
- Clearly distinguish AI-generated hypotheses from observed facts.

---

# 13. Demo Microservices

Build a small e-commerce system to generate realistic distributed telemetry.

## 13.1 Services

### API Gateway

Accepts HTTP requests and forwards them to the order service.

### Order Service

Creates orders and invokes the payment service.

### Payment Service

Processes simulated payments.

### Inventory Worker

Consumes Kafka order events and updates inventory.

### Notification Worker

Consumes order events and simulates notification delivery.

Use Go for the demo services where practical.

Instrument them with OpenTelemetry.

## 13.2 Failure injection

Implement deterministic failure modes.

| Failure | Expected evidence |
|---|---|
| Payment timeout | Error span and deadline-related log |
| Payment service unavailable | Failed RPC and upstream propagation |
| Duplicate Kafka delivery | Duplicate attempt with idempotent processing |
| Inventory worker crash | Consumer interruption and recovery |
| Database connection failure | Storage error and affected request trace |
| Delayed event processing | Timing gap and asynchronous span relationship |

Expose failure scenarios through scripts or configuration flags.

Example:

```bash
make demo-payment-timeout
make demo-duplicate-event
make demo-worker-crash
```

Every scenario must produce reproducible evidence.

---

# 14. Docker Compose

The initial environment should include:

- Kafka in single-node KRaft mode
- PostgreSQL
- OpenTelemetry Collector
- Go ingestor
- Go trace processor
- Go Parquet writer
- Go query API
- Python investigator
- Next.js dashboard
- Demo microservices

Use Docker volumes for persistent data.

Configure health checks and startup dependencies.

Provide reasonable local resource defaults.

Do not introduce ZooKeeper for a modern Kafka KRaft deployment.

## 14.1 Environment configuration

Create `.env.example` with settings such as:

```dotenv
KAFKA_BROKERS=kafka:9092
POSTGRES_DSN=postgres://traceflow:traceflow@postgres:5432/traceflow?sslmode=disable
OTLP_GRPC_PORT=4317
QUERY_API_PORT=8080
PARQUET_DATA_DIR=/data/telemetry
AI_PROVIDER=disabled
OLLAMA_BASE_URL=http://host.docker.internal:11434
```

Use environment variables for secrets and deployment-specific values.

Do not commit production credentials.

---

# 15. Observability of TraceFlow Itself

TraceFlow should instrument its own components.

Track:

- Telemetry ingestion rate
- Kafka publishing latency
- Consumer lag
- Processing failures
- DLQ count
- Parquet flush latency
- DuckDB query latency
- API request latency
- AI investigation duration

Expose structured logs and OpenTelemetry traces.

Avoid recursive telemetry ingestion loops by separating internal diagnostic telemetry from the demo application's monitored telemetry.

---

# 16. Testing Strategy

## 16.1 Unit tests

Cover:

- OTLP normalization
- Invalid identifiers
- Payload validation
- Trace graph reconstruction
- Missing parents
- Span links
- Retry classification
- Idempotency
- Parquet partition naming
- Evidence reference validation

## 16.2 Integration tests

Use actual Kafka and PostgreSQL instances.

Verify:

- OTLP payload reaches Kafka.
- Kafka records are persisted.
- Duplicate events do not create duplicate span records.
- Consumer restart does not lose acknowledged work.
- Failed records reach the DLQ.
- Parquet files are queryable.
- Trace search returns correct results.
- Incident evidence references resolve.

## 16.3 End-to-end tests

Create a failure in the demo application.

Verify that:

1. The trace appears in TraceFlow.
2. The failure is visible.
3. Relevant logs can be retrieved.
4. An investigation can be created.
5. The generated report references valid evidence.
6. The dashboard displays the investigation.

## 16.4 Reliability tests

Inject:

- Kafka unavailability
- PostgreSQL unavailability
- Consumer crashes
- Parquet write interruption
- Replayed messages
- Out-of-order spans

Document expected recovery behavior.

---

# 17. Performance Benchmarking

Create reproducible benchmark scripts.

## 17.1 Metrics

Measure:

- Ingested telemetry records per second
- p50/p95/p99 ingestion latency
- Kafka consumer lag
- Memory consumption
- CPU utilization
- Parquet write throughput
- DuckDB query latency
- Trace reconstruction completeness
- Recovery time after consumer restart
- Incident investigation latency

## 17.2 Benchmark scenarios

Run experiments with:

- Increasing numbers of demo services
- Increasing telemetry rates
- Different Kafka partition counts
- Different consumer batch sizes
- Different Parquet batch sizes
- Normal operation versus consumer restarts

Record machine specifications, configuration, dataset size, and benchmark duration.

## 17.3 Reporting

Create:

```text
benchmarks/
├── results/
├── scripts/
└── README.md
```

Do not publish invented performance improvements.

Compare results against a documented baseline.

---

# 18. Implementation Milestones for Codex

Implement sequentially.

Do not attempt to build the entire platform in one change.

## Milestone 0 — Repository foundation

Tasks:

- Initialize Go module.
- Create repository directories.
- Add Makefile.
- Add Docker Compose with Kafka and PostgreSQL.
- Add environment configuration.
- Add linting and formatting.
- Add GitHub Actions.
- Create initial README.

Acceptance criteria:

- `go test ./...` passes.
- `docker compose config` succeeds.
- Kafka and PostgreSQL become healthy.
- No secrets are committed.

## Milestone 1 — OTLP ingestion

Tasks:

- Implement OTLP gRPC receiver.
- Add trace and log normalization.
- Validate incoming records.
- Implement Kafka producer.
- Add integration tests.
- Add structured logging.

Acceptance criteria:

- A test client can export OTLP spans.
- Normalized records appear in Kafka.
- Invalid payloads are rejected.
- Kafka outages produce explicit errors.

## Milestone 2 — Reliable processing

Tasks:

- Implement Kafka consumer.
- Add PostgreSQL migrations.
- Persist spans idempotently.
- Implement retries and DLQ.
- Add trace summary generation.
- Add crash-recovery tests.

Acceptance criteria:

- Duplicate records do not create duplicate spans.
- Consumer restart recovers processing.
- Invalid records reach the DLQ.
- Kafka offsets are not committed prematurely.

## Milestone 3 — Trace correlation

Tasks:

- Build trace graph reconstruction.
- Preserve parent-child relationships.
- Support span links.
- Detect missing parents.
- Add asynchronous trace tests.

Acceptance criteria:

- Cross-service traces reconstruct correctly.
- Missing spans do not crash the processor.
- Out-of-order events produce consistent results.
- Kafka messaging relationships remain visible.

## Milestone 4 — Parquet and DuckDB

Tasks:

- Implement Parquet writer.
- Add file partitioning.
- Add atomic writes.
- Add manifest tracking.
- Integrate DuckDB.
- Implement analytical queries.

Acceptance criteria:

- Parquet files survive process restarts.
- Records remain queryable.
- Replayed Kafka messages do not inflate analytics.
- Interrupted writes recover safely.

## Milestone 5 — Query API

Tasks:

- Implement trace search.
- Implement trace details.
- Implement log retrieval.
- Implement service summaries.
- Add pagination and filters.
- Generate OpenAPI specification.

Acceptance criteria:

- All endpoints have tests.
- Invalid inputs return structured errors.
- Queries are bounded and cancellable.
- Trace details include correlation warnings.

## Milestone 6 — Demo environment

Tasks:

- Implement demo microservices.
- Instrument HTTP and gRPC calls.
- Propagate trace context through Kafka.
- Add deterministic failure injection.
- Add load-generation scripts.

Acceptance criteria:

- Successful requests produce correlated traces.
- Payment failures produce visible error spans.
- Asynchronous worker spans remain linked.
- Failure scenarios are reproducible.

## Milestone 7 — AI investigator

Tasks:

- Implement evidence retrieval.
- Create structured report schema.
- Add deterministic fallback analysis.
- Integrate optional Ollama model.
- Validate evidence references.
- Persist incident reports.

Acceptance criteria:

- Investigation succeeds without a model.
- Model-generated reports contain valid evidence IDs.
- Unsupported claims are not presented as confirmed facts.
- Invalid reports fail validation.

## Milestone 8 — Dashboard

Tasks:

- Implement overview page.
- Implement trace search.
- Implement trace waterfall.
- Implement correlated log view.
- Implement incident investigation UI.
- Add loading, empty, and error states.

Acceptance criteria:

- Demo failures are discoverable in the UI.
- Trace relationships are understandable.
- Evidence references are clickable.
- The UI works with the local API.

## Milestone 9 — Hardening

Tasks:

- Add end-to-end tests.
- Add reliability tests.
- Add benchmark scripts.
- Review security boundaries.
- Document recovery behavior.
- Publish example benchmark results.
- Finalize setup documentation.

Acceptance criteria:

- Clean installation works.
- Failure demonstrations work.
- Tests pass.
- Benchmark commands are reproducible.
- Documentation matches the implementation.

---

# 19. Coding Standards

## Go

- Use idiomatic Go.
- Pass `context.Context` through I/O operations.
- Use explicit error handling.
- Avoid unnecessary abstractions.
- Prefer small interfaces defined by consumers.
- Use structured logging.
- Close network connections and file handles.
- Add unit tests for nontrivial logic.
- Avoid unbounded goroutine creation.
- Run `go test -race` where applicable.

## Python

- Use type hints.
- Use Pydantic for investigation schemas.
- Keep model adapters separate from business logic.
- Validate external responses.
- Use deterministic tests with mocked model outputs.

## TypeScript

- Enable strict mode.
- Use typed API clients.
- Validate external API responses.
- Handle loading, empty, and failure states.
- Avoid unnecessary client-side dependencies.

## SQL

- Use migrations.
- Parameterize inputs.
- Add indexes based on query requirements.
- Document consistency assumptions.
- Avoid premature denormalization.

---

# 20. CI/CD

Configure GitHub Actions to run:

```text
Go formatting and tests
Go static analysis
Python lint and tests
TypeScript lint and type checks
Docker Compose validation
Integration tests
```

Use pinned action versions and reproducible dependency management.

Do not require paid cloud infrastructure.

---

# 21. Documentation Requirements

The final repository must include:

### README.md

- Project introduction
- Architecture overview
- Screenshots
- Local installation
- Demo commands
- Supported features
- Limitations
- Benchmark summary

### docs/architecture.md

- Service responsibilities
- Data flow
- Kafka processing semantics
- Storage design
- Trace correlation

### docs/reliability.md

- Retry behavior
- Idempotency strategy
- Crash recovery
- DLQ handling
- Known failure modes

### docs/benchmarks.md

- Hardware
- Dataset
- Workload
- Configuration
- Results
- Limitations

### docs/ai-investigation.md

- Evidence retrieval
- Model adapters
- Report schema
- Validation
- Known limitations

---

# 22. Definition of Done

TraceFlow v1.0 is complete when:

- The entire system starts locally.
- Demo services emit real OpenTelemetry traces and logs.
- Telemetry flows through Kafka.
- Consumers recover from restarts.
- Duplicate processing is handled safely.
- Cross-service traces can be reconstructed.
- Parquet telemetry can be queried through DuckDB.
- A user can search and inspect traces through the dashboard.
- A user can trigger a deterministic failure.
- The AI investigator can produce a structured, evidence-linked report.
- The application works without paid external services.
- Integration and end-to-end tests pass.
- Reliability and performance benchmarks are documented.
- The repository contains reproducible setup instructions.

---

# 23. Instructions for Codex

You are implementing TraceFlow from scratch.

Follow this specification as the source of truth.

For each milestone:

1. Inspect the existing repository before making changes.
2. Explain the implementation plan briefly.
3. Implement only the current milestone.
4. Add or update relevant tests.
5. Run formatting, tests, and build checks.
6. Fix failures before moving forward.
7. Update README and implementation progress.
8. Summarize files changed and verification results.
9. Identify any incomplete requirements.

Do not silently skip acceptance criteria.

Do not invent benchmark numbers.

Do not claim an implementation is production-ready without verification.

Prefer correct, testable implementations over unnecessary complexity.

**Start with Milestone 0 only. Do not proceed to Milestone 1 until Milestone 0 is verified.**