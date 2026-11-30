# TraceFlow

TraceFlow is a self-hosted tool for investigating failures across distributed services. Give it a trace ID and it shows the request’s path, the operations that failed, the logs recorded for that trace, and the evidence behind an incident report.

[Explore the public recorded demo](https://traceflow-recorded-demo.vercel.app/demo) to compare two demo releases, follow a failed checkout through its trace and logs, and inspect the saved investigation. [Recorded failure groups](https://traceflow-recorded-demo.vercel.app/demo/failures) show how many distinct traces shared each payment error in a separate run. Open a group's example to see its matching span and logs. All demo pages use captured data and work independently of the live backend.

The included order-processing demo illustrates why this matters. A customer sees HTTP 504 at the gateway. Open the trace and you can see that the order service called `Payment/Charge`, waited for its deadline, and propagated the error upstream. In a successful order, the HTTP request can finish before inventory and notification finish processing. Their Kafka spans still link back to the order that triggered them.

![A payment-timeout investigation with observations linked to evidence](docs/dashboard-investigation.png)

## Try a failure locally

Use a checkout of the [end-to-end branch](https://github.com/Aksshay88/TraceFlow/tree/traceflow-end-to-end). Start Docker with the Compose plugin installed. From the project root, run:

```sh
# On first setup, copy the local-development defaults.
cp -n .env.example .env
make smoke
make demo-payment-timeout
```

The demo prints an order ID and trace ID. A failed receipt with `payment deadline exceeded` is the expected outcome for this scenario.

1. Open [Traces](http://localhost:3000/?status=ERROR). Select the request corresponding to the returned trace ID, or open `http://localhost:3000/traces/<trace_id>` directly.
2. In the waterfall, follow the gateway request to the order service and payment RPC. Compare the caller’s deadline with the payment service’s span events. Scroll down for correlated logs. The log archive can take a moment to catch up.
3. Select **Investigate trace**. Follow an evidence citation in the report, then **Source telemetry** to inspect its origin. The report can be reopened from [Recent incidents](http://localhost:3000/incidents).

The default investigator works locally without a model or API key. Run `make down` to stop the stack and keep its data volumes.

## Compare two releases

With the stack running, run `make demo-releases`. This starts two temporary gateway instances of the same demo build, tagged `demo-v1` and `demo-v2`. The first handles three successful orders. The second handles two successes and one injected payment timeout. Both export their measured spans and logs before shutting down.

Open [the demo release comparison](http://localhost:3000/releases?service=demo-gateway&baseline=demo-v1&candidate=demo-v2). For each endpoint, compare request counts, p95 latency, error counts, and the change in error rate. **Trace** opens a representative request at its server span. **Span logs** opens archived logs for that exact span. **Compare traces** opens both requests side by side. **Link to this time window** preserves the observation interval.

For your own releases, instrument inbound requests with OpenTelemetry server spans and set the resource attributes `service.name` and `service.version`. Use a stable HTTP route template and method. If a route is absent, TraceFlow groups by span operation name. Requests are counted by span start time in the selected window. Client spans and unversioned spans are excluded. An endpoint observed in only one release shows **No samples** for the other. Error rates use recorded span status `ERROR`. Percentiles and rates describe the captured requests, so compare the sample counts when interpreting a change.

## Compare a successful run with a failure

Open [Compare traces](http://localhost:3000/compare). Pick a recent pair from the same workload, or enter the trace IDs printed by two demo commands. For example, use `make demo-success` as the baseline and `make demo-payment-timeout` as the comparison. You can also start from **Compare this trace** in a waterfall.

**First observed change** identifies the earliest recorded addition, status change, or significant duration difference in the comparison run. An added operation is visible at its start. A matched operation's final status and duration are known at completion. Duration differences must reach both 10 ms and 25% of baseline duration to be flagged. Missing operations appear separately because their absence has no timestamp. Repeated calls under the same parent pair in start order, so overlapping retries and clock skew can make the order ambiguous.

Select **Inspect first change logs** or **Inspect** beside any operation to compare its archived logs. Each column queries its own trace and span ID. The comparison URL can be reopened by someone with access to the same instance.

## System architecture

The diagram shows the demo workload, the telemetry pipeline, and the read paths used by the dashboard. The order topic and telemetry topics share one Kafka broker. The PostgreSQL tables shown in different parts of the diagram share one database.

```mermaid
flowchart TB
    subgraph Demo["Order-processing demo"]
        G["Gateway"] -->|HTTP POST /orders| O["Order service"]
        O -->|Insert order| D[("Demo order and worker-effect tables")]
        O -->|gRPC Payment/Charge| P["Payment service"]
        O -->|Paid order with trace context| K["traceflow.demo.orders.v1"]
        K --> I["Inventory worker"]
        K --> N["Notification worker"]
        I -->|Reserve inventory once per order| D
        N -->|Record delivery once per order| D
    end

    subgraph Ingest["Telemetry ingestion"]
        SDK["OpenTelemetry Go SDKs in all five demo services"]
        SDK -->|OTLP/gRPC spans and logs| C["OpenTelemetry Collector"]
        C -->|Batch and export| V["Go ingestor: validate and normalize"]
        V -->|Wait for Kafka acknowledgments| T["traceflow.telemetry.v1"]
    end

    subgraph Store["Independent Kafka consumer groups"]
        T --> TP["traceflow-trace-processor"]
        T --> PW["traceflow-parquet-writer"]
        TP -->|Upsert span and recompute summary in one transaction| PG[("PostgreSQL: spans and traces")]
        PW -->|Write, sync, and rename| F[("Parquet files: signal / date / service")]
        PW -->|Register files and claim event IDs| M[("PostgreSQL: manifest and replay checkpoints")]
        TP -->|Invalid record| DLQ["traceflow.telemetry.dlq.v1"]
        PW -->|Invalid record| DLQ
    end

    subgraph Read["Query and investigation"]
        UI["Next.js dashboard"] -->|Server-side JSON requests| API["Go query API"]
        API -->|Search and rebuild trace graph| PG
        API --> Q["Embedded DuckDB"]
        Q -->|Look up registered paths| M
        Q -->|Read matching files| F
        API -->|Collect graph and log evidence| R["Go investigator"]
        R -.->|Optional constrained hypothesis selection| L["Ollama"]
        API -->|Save or retrieve report and evidence| DB[("PostgreSQL: investigations")]
    end
    G -.-> SDK
    O -.-> SDK
    P -.-> SDK
    I -.-> SDK
    N -.-> SDK
```

### How a trace crosses HTTP, gRPC, and Kafka

On the successful path the gateway calls the order service over HTTP. The order service inserts the order, calls payment over gRPC, and publishes a Kafka record. The producer injects W3C Trace Context into the record headers. Each worker extracts it and records a consumer span with an explicit link to the producer span.

```mermaid
sequenceDiagram
    participant G as Gateway
    participant O as Order service
    participant P as Payment service
    participant K as Kafka order topic
    participant I as Inventory
    participant N as Notification
    G->>O: POST /orders with trace context
    O->>P: Payment/Charge with gRPC context
    alt Payment succeeds
        P-->>O: OK
        O->>K: Publish order with traceparent
        K-->>O: Acknowledge publish
        O-->>G: HTTP 202 accepted
        par Independent inventory group
            K->>I: Consume order
            I->>I: Record inventory effect
            I-->>K: Commit offset
        and Independent notification group
            K->>N: Consume order
            N->>N: Record delivery effect
            N-->>K: Commit offset
        end
    else Payment deadline expires
        O-->>G: HTTP 504
        Note over O,P: RPC spans and deadline events identify the failed call
    end
```

The parent span ID determines the hierarchy. Start and end times determine placement in the waterfall. This preserves relationships even when service clocks differ or a child arrives first. A missing parent produces a warning until its span arrives. Same-trace and cross-trace links retain their target IDs. A successful request can display `UNSET` when instrumentation recorded no explicit span status. The HTTP and RPC result codes remain visible in the span attributes.

## Technology stack

| Layer | Implementation | Responsibility |
| --- | --- | --- |
| Demo workload | Go, `net/http`, gRPC, Protocol Buffers, PostgreSQL | Gateway, order, payment, inventory, and notification services with repeatable failure injection |
| Instrumentation | OpenTelemetry Go trace and log SDKs, `otelhttp`, `otelgrpc`, `otelslog`, W3C Trace Context | Propagate request identity and export spans, events, links, and correlated application logs |
| Collection | OpenTelemetry Collector 0.165.0, OTLP/gRPC | Receive demo telemetry, limit memory, batch, and forward to the ingestor |
| Event transport | Apache Kafka 4.2.2 in single-node KRaft mode, franz-go | Carry orders and normalized telemetry, partition records, and track independent consumer offsets |
| Operational storage | PostgreSQL 17.11, pgx v5, versioned SQL migrations | Store span revisions, trace summaries, archive manifests, checkpoints, and incident reports |
| Analytical storage | Apache Parquet, parquet-go, embedded DuckDB via duckdb-go | Archive immutable span/log records and query registered files by trace, service, and time |
| Investigation | Go evidence collector, deterministic report generator, optional Ollama | Assemble source references, validate citations, and persist the evidence alongside its report |
| Query and UI | Go HTTP API, OpenAPI 3.1.1, Next.js 16, React 19, TypeScript, Zod | Serve bounded queries and display trace search, service summaries, waterfalls, and investigations |
| Delivery and verification | Docker Compose, Make, GitHub Actions, Go tests and race detector, Playwright/Chromium, Python benchmark scripts | Start the stack, exercise crash boundaries, verify the browser workflow, and measure local workloads |

Backend builds use Go 1.26. Local Go tests need CGO and a C compiler for DuckDB. The dashboard container uses Node.js 24. Dependency versions are recorded in [go.mod](go.mod) and the [dashboard lockfile](dashboard/package-lock.json).

## Storage and delivery guarantees

| Boundary | What happens on success | What happens on failure or replay |
| --- | --- | --- |
| OTLP export | The ingestor validates the entire export and waits for Kafka acknowledgment. Trace-associated records use the trace ID as the Kafka key. | Invalid data returns a gRPC error. A retry after an ambiguous acknowledgment can repeat event IDs. |
| Kafka to PostgreSQL | The processor upserts the span keyed by trace ID and span ID, then recomputes the trace summary in the same transaction. It commits the source offset afterward. | Replay preserves one row per span. Invalid records go to the dead-letter topic before their offsets advance. Persistent storage errors leave work uncommitted. |
| Kafka to Parquet | The writer claims event IDs, syncs a temporary file, atomically renames it, then commits its manifest and claims before committing Kafka offsets. | The first durable event with a given ID supplies its analytical record. Startup recovery checks registered files and removes abandoned files. |
| Trace to report | The investigator collects failed spans, parent context, events, links, warnings, and archived logs. Each finding cites evidence stored with the report. | A report can be inconclusive. Invalid model selections or timeouts retain the deterministic report. |

Trace details use the latest stored PostgreSQL span revision. Analytics uses the first durable copy of each event ID. Span identity derives from the original trace and span IDs. Log identity derives from normalized source metadata and content. Trace lookup in the archive uses per-file trace IDs to prune unrelated files before DuckDB reads them. Configure exporters to remove sensitive attributes and bodies before export. Keep the PostgreSQL catalog and Parquet files together when backing up or restoring the stack.

## Demo scenarios

| Command | Evidence to inspect |
| --- | --- |
| `make demo-success` | HTTP 202, successful payment RPC, and both worker spans linked to the Kafka producer |
| `make demo-payment-timeout` | HTTP 504, failed payment RPC, and deadline-related span events and logs |
| `make demo-payment-unavailable` | Failed RPC and upstream HTTP 502 |
| `make demo-database-failure` | Failed order database connection and HTTP 503 |
| `make demo-duplicate-event` | Duplicate processing attempts and one durable effect per worker and order |
| `make demo-worker-crash` | Inventory worker failure before offset commit, followed by recovery |
| `make demo-delayed-processing` | Inventory consumer span after the injected 650 ms delay, linked to its producer |

## Service health and dependencies

Open [Failure groups on the Incidents page](http://localhost:3000/incidents#failure-groups) to see which failures recur. Each group counts distinct traces containing a failed span with the same service, operation, and recorded error. If one trace reports errors in several services, it can appear in several groups. First and last seen use span completion times in the selected window. **Open trace** highlights the latest matching span, and **Span logs** opens only the logs associated with that span. Groups are available as soon as failed spans are stored, even before anyone saves an investigation.

The **Services** page shows each service's trace count, failed trace count, error rate, and p95 duration over the last hour. Select a service to inspect its latency percentiles and recent failed traces. Duration spans the first to last recorded span from that service within a trace.

The **Dependencies** page shows cross-service parent and span-link relationships observed in the selected time window. Each row links to a source trace and span logs. Missing spans and sampling can leave relationships out. A span link's direction follows the recorded link, which may differ from request flow.

![Service dependencies in the order demo, with span counts, errors, and links to trace evidence](docs/service-dependencies.png)

The **Traces** page can filter by service, status, and minimum duration.

## Endpoints and source map

| Local address | Use |
| --- | --- |
| [Dashboard](http://localhost:3000/overview) | Overview, trace search, service metrics, recent incidents |
| [API contract](http://localhost:8080/openapi.json) | Request parameters, cursor pagination, response types, and errors |
| [API readiness](http://localhost:8080/readyz) | PostgreSQL schema and DuckDB readiness |
| `127.0.0.1:8090/orders` | Demo order entry point |
| `127.0.0.1:4317` | Host OTLP/gRPC ingestion endpoint |
| `127.0.0.1:19092`, `127.0.0.1:5432` | Kafka and PostgreSQL host listeners |

The API supports trace search, trace details and logs, service summaries, overview counts, incident creation, and report retrieval. For example:

```sh
curl 'http://127.0.0.1:8080/api/v1/traces?service=demo-payment&status=ERROR&limit=5'
```

Explore the [demo instrumentation](internal/demo), [OTLP receiver](internal/otlp), [Kafka clients](internal/kafka), [trace processor](internal/processor), [correlation engine](internal/correlation), [storage implementations](internal/storage), [investigator](internal/investigator), and [dashboard](dashboard/app). Deployment settings live in [Compose](docker-compose.yml) and [.env.example](.env.example).

## Verification and operating limits

```sh
make check             # Format check, vet, unit tests, race checks, build, Compose validation
make test-integration  # Live ingestion, queries, correlation and Parquet analytics
make test-demo         # All seven scenarios and incident persistence
```

For browser verification, populate both demo versions with `make demo-releases` from the project root. Then run `npm ci`, `npx playwright install chromium`, then `npm run test:e2e` in `dashboard/` with the stack running. The browser test creates a payment failure, opens its waterfall, investigates it, and follows a citation using the keyboard. Run outage and recovery tests on a disposable stack. See the [recovery guide](docs/reliability.md).

Four one-minute local workloads completed **1,013 order-to-investigation workflows** with one or four concurrent clients. These timings include waiting for telemetry and archived logs. The deployment uses one Kafka broker, one PostgreSQL instance, and one filesystem per Parquet writer. Host power loss, multi-node failover, and peak ingestion capacity remain unverified. The local API has no user authentication and publishes its host ports on loopback.

See the [benchmark report](docs/benchmarks.md), [raw measurements](benchmarks/results/2026-11-29), [optional Ollama setup](docs/ai-investigation.md), [implementation specification](IMPLEMENTATION.md), and [verification checklist](REMAINING_WORK.md).
