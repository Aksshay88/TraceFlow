# Reliability and recovery

The trace processor and Parquet writer use separate Kafka consumer groups. Each commits a source offset after the durable write succeeds. Span upserts use the trace and span ID. Parquet recovery uses its event ID checkpoint and file manifest to discard unfinished files and avoid counting a replay twice.

The processor uses bounded retries for transient writes. Malformed records go to the dead-letter topic before their source offsets advance. Invalid or oversized raw telemetry may be present in that topic, so apply the same access rules as for traces and logs.

The demo provides intentional timeouts, simulated payment unavailability, a failed database connection, duplicate delivery, a worker crash, and delayed processing. The inventory and notification effects have unique keys so replay preserves a single effect per worker and order.

`make test-recovery` starts workers with injected crash and transaction boundaries. Stop the regular processor in the test stack first. The PostgreSQL outage script stops and restores that stack's database and tests API readiness. `make test-outage` expects Kafka to be stopped and checks that the ingestor rejects an export. Use an isolated Compose project for outage tests.

The Compose setup provides process recovery tests on a single host. Power-loss recovery and multi-node failover remain unverified.
