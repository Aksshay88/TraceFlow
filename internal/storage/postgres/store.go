// Package postgres persists spans and their derived trace summaries.
package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"traceflow/internal/reliability"
	"traceflow/internal/telemetry"
	"traceflow/migrations"
)

type Store struct {
	pool *pgxpool.Pool
}

func Open(ctx context.Context, dsn string) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, errors.New("invalid POSTGRES_DSN")
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("open PostgreSQL pool: %w", err)
	}
	return &Store{pool: pool}, nil
}

func (s *Store) Close() { s.pool.Close() }

// Migrate applies the schema and records its version in the same transaction.
func (s *Store) Migrate(ctx context.Context) error {
	const migrationLock int64 = 0x5472616365466c6f
	return pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", migrationLock); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "CREATE TABLE IF NOT EXISTS schema_migrations (version INTEGER PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW())"); err != nil {
			return err
		}
		for i, script := range migrations.All {
			version := i + 1
			tag, err := tx.Exec(ctx, "INSERT INTO schema_migrations (version) VALUES ($1) ON CONFLICT DO NOTHING", version)
			if err != nil {
				return err
			}
			if tag.RowsAffected() == 0 {
				continue
			}
			if _, err := tx.Exec(ctx, script); err != nil {
				return fmt.Errorf("apply migration %d: %w", version, err)
			}
		}
		return nil
	})
}

// SaveSpan stores a span revision and recomputes its summary atomically. The
// source position prevents an earlier Kafka replay from replacing a revision.
func (s *Store) SaveSpan(ctx context.Context, event telemetry.Envelope, raw []byte, partition int32, offset int64) error {
	err := pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		// Serialize writers to a trace, including writers from different partitions.
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1::text, 0))", event.TraceID); err != nil {
			return fmt.Errorf("lock trace: %w", err)
		}
		tag, err := tx.Exec(ctx, upsertSpanSQL, event.TraceID, event.SpanID, event.ParentSpanID,
			event.ServiceName, event.Operation, int64(event.StartTimeUnixNano), int64(event.EndTimeUnixNano),
			event.Status, raw, partition, offset)
		if err != nil {
			var pgErr *pgconn.PgError
			if errors.As(err, &pgErr) {
				switch pgErr.Code {
				case "22P05", "22021", "22003":
					return fmt.Errorf("%w: PostgreSQL cannot represent span data (SQLSTATE %s)", reliability.ErrPermanent, pgErr.Code)
				}
			}
			return fmt.Errorf("upsert span: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return nil
		}
		if _, err := tx.Exec(ctx, summarizeTraceSQL, event.TraceID); err != nil {
			return fmt.Errorf("update trace summary: %w", err)
		}
		return nil
	})
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) {
			return fmt.Errorf("store span: PostgreSQL SQLSTATE %s", pgErr.Code)
		}
		return fmt.Errorf("store span: %w", err)
	}
	return nil
}

const upsertSpanSQL = `
INSERT INTO spans (trace_id, span_id, parent_span_id, service_name, operation,
    start_time_ns, end_time_ns, status, attributes, resource_attributes, envelope,
    source_partition, source_offset)
VALUES ($1, $2, NULLIF($3::text, ''), $4, $5, $6, $7, $8,
    COALESCE(NULLIF($9::jsonb -> 'attributes', 'null'::jsonb), '{}'::jsonb),
    COALESCE(NULLIF($9::jsonb -> 'resource_attributes', 'null'::jsonb), '{}'::jsonb), $9::jsonb, $10, $11)
ON CONFLICT (trace_id, span_id) DO UPDATE SET
    parent_span_id = EXCLUDED.parent_span_id, service_name = EXCLUDED.service_name,
    operation = EXCLUDED.operation, start_time_ns = EXCLUDED.start_time_ns,
    end_time_ns = EXCLUDED.end_time_ns, status = EXCLUDED.status,
    attributes = EXCLUDED.attributes, resource_attributes = EXCLUDED.resource_attributes,
    envelope = EXCLUDED.envelope, source_partition = EXCLUDED.source_partition,
    source_offset = EXCLUDED.source_offset
WHERE (spans.source_partition, spans.source_offset) < (EXCLUDED.source_partition, EXCLUDED.source_offset)`

const summarizeTraceSQL = `
WITH summary AS (
    SELECT MIN(start_time_ns) AS first_ns, MAX(end_time_ns) AS last_ns,
        COUNT(*) AS span_count, COUNT(*) FILTER (WHERE status = 'ERROR') AS error_count
    FROM spans WHERE trace_id = $1
), root AS (
    SELECT service_name, operation FROM spans
    WHERE trace_id = $1 AND parent_span_id IS NULL
    ORDER BY start_time_ns, span_id LIMIT 1
)
INSERT INTO traces (trace_id, root_service, root_operation, start_time, end_time,
    start_time_ns, end_time_ns, duration_ms, span_count, error_count)
SELECT $1, root.service_name, root.operation,
    to_timestamp(first_ns / 1000000000) + (first_ns % 1000000000 / 1000) * interval '1 microsecond',
    to_timestamp(last_ns / 1000000000) + (last_ns % 1000000000 / 1000) * interval '1 microsecond',
    first_ns, last_ns, (last_ns - first_ns)::double precision / 1000000, span_count, error_count
FROM summary LEFT JOIN root ON TRUE
ON CONFLICT (trace_id) DO UPDATE SET
    root_service = EXCLUDED.root_service, root_operation = EXCLUDED.root_operation,
    start_time = EXCLUDED.start_time, end_time = EXCLUDED.end_time,
    start_time_ns = EXCLUDED.start_time_ns, end_time_ns = EXCLUDED.end_time_ns,
    duration_ms = EXCLUDED.duration_ms, span_count = EXCLUDED.span_count,
    error_count = EXCLUDED.error_count, updated_at = NOW()
WHERE (traces.root_service, traces.root_operation, traces.start_time_ns, traces.end_time_ns,
    traces.span_count, traces.error_count) IS DISTINCT FROM
    (EXCLUDED.root_service, EXCLUDED.root_operation, EXCLUDED.start_time_ns, EXCLUDED.end_time_ns,
    EXCLUDED.span_count, EXCLUDED.error_count)`
