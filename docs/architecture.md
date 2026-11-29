# Architecture

The demo gateway forwards orders to the order service, which stores them in PostgreSQL and calls the payment service over gRPC. Paid orders go to Kafka. Inventory and notification consume independently and apply each order effect once.

OpenTelemetry sends spans and logs through the Collector to the ingestor. The ingestor publishes normalized envelopes to Kafka. The trace processor builds PostgreSQL trace and span records. A separate consumer writes immutable Parquet files and records their location and event IDs in PostgreSQL. DuckDB reads the registered Parquet files for log and analytical queries.

The query API rebuilds the parent hierarchy from stored span IDs and exposes asynchronous links and missing-parent warnings. It also assembles evidence, validates incident reports, and saves them to PostgreSQL. The Next.js dashboard calls the Go API from the server. Its browser interactions render data received through that server.

The demo uses a single Kafka broker, PostgreSQL instance, and Parquet writer. Compose binds published services to loopback.
