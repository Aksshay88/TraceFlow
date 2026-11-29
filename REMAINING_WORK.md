# Remaining Work

Audit date: 2026-11-29

Milestones 0–9 have local implementations. The checklist records verified behavior and remaining operational limits.

## Existing implementation

- [x] Compose, Kafka, PostgreSQL, Go module, CI foundation
- [x] OTLP trace and log ingestion with Kafka publishing
- [x] PostgreSQL span processing, idempotency, summaries, retries and DLQ
- [x] Trace graph, missing-parent warnings and asynchronous links
- [x] Parquet writer, manifest, replay checkpoint and DuckDB queries
- [x] Go query API and OpenAPI document
- [x] Instrumented demo services and configured success/failure scenarios

## Known gaps and unverified work

- Hosted verification is tracked in [branch CI runs](https://github.com/Aksshay88/TraceFlow/actions?query=branch%3Atraceflow-end-to-end).
- [x] `make test-demo` verifies all seven scenarios and a stored incident report.
- [ ] Host power-loss and multi-node failover recovery are untested.
- [x] Verify an installed local Ollama model against the payment-timeout investigation API.

## Milestone 7

### M7A — Evidence collection

- [x] Build deterministic bundles from trace graphs and source-identified logs.
- [x] Include failed spans, span events, correlation warnings, services, and a timestamped sequence.
- [x] Assign stable IDs derived from span/event source identifiers.
- [x] Bound item count and bundle size. Omit arbitrary span attributes.
- [x] Test deterministic IDs, missing parents, log sources, and trace mismatch.
- [x] Test item/byte limits, deterministic IDs, missing-parent warnings, and source logs.
- [x] Verify bundle construction from persisted trace details and archived logs in the query API integration test.

### M7B — RCA generation and validation

- [x] Add structured report schema and deterministic fallback.
- [x] Reject unknown evidence references. Separate observations from hypotheses and support inconclusive results.
- [x] Persist completed fallback investigations through the API and verify a live payment timeout against PostgreSQL.
- [x] Verify the incident API handles persistence errors without exposing storage details.

### M7C — Optional Ollama

- [x] Add an optional Ollama adapter using evidence IDs and types only.
- [x] Keep deterministic fallback when disabled or unavailable.
- [x] Test sensitive-text exclusion, deadlines, malformed responses, and unknown citations with a local HTTP fixture.
- [x] Verify a constrained, cited selection from smollm2:135m on real stored telemetry.

## Milestone 8

### M8A — Dashboard foundation

- [x] Add strict Next.js/TypeScript app and validated API client.
- [x] Build trace search, service summaries, and loading, empty, and error states.
- [x] Add overview counts, recent errors, and a navigable list of saved incidents. Verify rendered search and service results against the running API. Dashboard requests are made on the server.

### M8B — Trace and incident UI

- [x] Add trace waterfall, async links, correlated logs, and warnings.
- [x] Add investigation action and evidence-linked report view.
- [x] Verify a complete investigation and keyboard citation navigation with Chromium.

## Milestone 9

### M9A — End-to-end and reliability

- [x] Automate seven demo scenarios and verify the dashboard investigation in Chromium.
- [x] Verify Kafka and PostgreSQL outages, processor and Parquet crash recovery, and replay in an isolated stack.

### M9B — Benchmarks, security, documentation

- [x] Record the short baseline plus four sustained 60-second cells, Kafka group lag, CPU/memory snapshots and Parquet record throughput.
- [x] Review local access boundaries. Restrict incident write origins and JSON input. Validate reports when loading them.
- [x] Document installation and recovery limits. Start with new Compose volumes and pass the local test suite.
