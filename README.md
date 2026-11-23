# TraceFlow

TraceFlow is a self-hosted observability and incident investigation platform under development. It is designed to correlate distributed traces and logs and produce incident reports linked to the underlying telemetry.

## Milestone 0

The repository foundation includes a single Go module, shared environment configuration, and Docker Compose services for a single-node Kafka KRaft broker and PostgreSQL. Each service stores data in a named volume. Kafka's health check lists topics through the Compose network. PostgreSQL's health check runs a SQL query over TCP with the configured database credentials.

The [implementation specification](IMPLEMENTATION.md) defines the planned data flow from OpenTelemetry through Kafka to trace and analytical storage, the Query API, the dashboard, and the investigator. The current environment runs the two infrastructure services. Telemetry ingestion is the next milestone.

## Run locally

Install Go 1.25 or newer, Make, and Docker with the Compose plugin. Start Docker, then run from the repository root.

```sh
cp .env.example .env
make check
make smoke
```

`make check` verifies Go formatting, runs `go vet`, tests and race detection, builds Go packages, and validates the Compose configuration. `make smoke` starts both services, waits for healthy status, and shows their status. CI runs the same checks on pushes and pull requests. Python and TypeScript checks will be added when those components have code.

| Service | Compose network | Local host |
| --- | --- | --- |
| Kafka | `kafka:9092` | `127.0.0.1:19092` |
| PostgreSQL | `postgres:5432` | `127.0.0.1:5432` |

The host ports bind to loopback by default. If a port is in use, set `KAFKA_HOST_PORT` or `POSTGRES_HOST_PORT` in `.env`. The application settings in `.env.example` use the Compose-network addresses. For a host client, use the host addresses with the published ports. If you change the database name, user, or password, update `POSTGRES_DSN` to match. PostgreSQL applies its initialization settings when the data volume is first created.

`.env.example` contains public local-development defaults. Keep real credentials in your ignored `.env` or your deployment's secret store.

Use `docker compose logs kafka postgres` to inspect startup failures. Run `make down` to stop the services and keep their named data volumes.

## Verification

Milestone 0 passed local formatting, vet, Go unit and race tests, and the Go build. Compose validated with both built-in defaults and `.env.example`. The startup smoke test reported both services healthy, and both published TCP ports accepted connections.

The GitHub Actions workflow was checked locally. A hosted run is pending publication to GitHub.
