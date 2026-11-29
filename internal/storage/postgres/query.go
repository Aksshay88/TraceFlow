package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"traceflow/internal/storage"
	"traceflow/internal/telemetry"
)

const traceStatusSQL = `CASE
    WHEN t.error_count > 0 THEN 'ERROR'
    WHEN EXISTS (SELECT 1 FROM spans s WHERE s.trace_id = t.trace_id AND s.status = 'OK') THEN 'OK'
    ELSE 'UNSET'
END`

const traceColumnsSQL = `t.trace_id, ` + traceStatusSQL + `,
    t.root_service, t.root_operation, t.start_time_ns, t.end_time_ns,
    COALESCE(t.duration_ms, 0), t.span_count, t.error_count`

type rowScanner interface {
	Scan(...any) error
}

func scanTrace(row rowScanner) (storage.TraceSummary, error) {
	var trace storage.TraceSummary
	err := row.Scan(&trace.TraceID, &trace.Status, &trace.RootService, &trace.RootOperation,
		&trace.StartNS, &trace.EndNS, &trace.DurationMS, &trace.SpanCount, &trace.ErrorCount)
	if errors.Is(err, pgx.ErrNoRows) {
		return trace, storage.ErrNotFound
	}
	return trace, err
}

func (s *Store) SearchTraces(ctx context.Context, filter storage.TraceFilter) ([]storage.TraceSummary, error) {
	var cursorTime *int64
	var cursorID string
	if filter.After != nil {
		cursorTime, cursorID = &filter.After.StartNS, filter.After.TraceID
	}
	rows, err := s.pool.Query(ctx, `
        SELECT `+traceColumnsSQL+`
        FROM traces t
        WHERE ($1::text = '' OR EXISTS (
            SELECT 1 FROM spans s WHERE s.trace_id = t.trace_id AND s.service_name = $1
        ))
        AND ($2::text = '' OR (`+traceStatusSQL+`) = $2)
        AND ($3::bigint IS NULL OR t.start_time_ns >= $3)
        AND ($4::bigint IS NULL OR t.start_time_ns < $4)
        AND COALESCE(t.duration_ms, 0) >= $5
        AND ($6::bigint IS NULL OR (t.start_time_ns, t.trace_id) < ($6, $7))
        ORDER BY t.start_time_ns DESC, t.trace_id DESC LIMIT $8
    `, filter.Service, filter.Status, filter.StartNS, filter.EndNS, filter.MinDurationMS, cursorTime, cursorID, filter.Limit)
	if err != nil {
		return nil, fmt.Errorf("search traces: %w", err)
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (storage.TraceSummary, error) {
		return scanTrace(row)
	})
}

const traceByIDSQL = `SELECT ` + traceColumnsSQL + ` FROM traces t WHERE t.trace_id = $1`

func (s *Store) TraceSummary(ctx context.Context, traceID string) (storage.TraceSummary, error) {
	return scanTrace(s.pool.QueryRow(ctx, traceByIDSQL, traceID))
}

// TraceDetails reads metadata and span envelopes from the same snapshot.
func (s *Store) TraceDetails(ctx context.Context, traceID string) (storage.TraceSummary, []telemetry.Envelope, error) {
	const maxSpans int64 = 1000
	const maxSpanBytes = 8 << 20
	var summary storage.TraceSummary
	var spans []telemetry.Envelope
	err := pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		var err error
		summary, err = scanTrace(tx.QueryRow(ctx, traceByIDSQL, traceID))
		if err != nil {
			return err
		}
		if int64(summary.SpanCount) > maxSpans {
			return storage.ErrQueryLimit
		}
		spans, err = readSpans(ctx, tx, traceID, maxSpans, maxSpanBytes)
		return err
	})
	return summary, spans, err
}

func (s *Store) ListServices(ctx context.Context, after string, limit int) ([]string, error) {
	rows, err := s.pool.Query(ctx, `
        SELECT DISTINCT service_name FROM spans WHERE service_name > $1
        ORDER BY service_name LIMIT $2
    `, after, limit)
	if err != nil {
		return nil, fmt.Errorf("list services: %w", err)
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

// ServiceSummary counts distinct traces represented by this service's spans
// in the window. A request fails if any of its selected service spans failed.
func (s *Store) ServiceSummary(ctx context.Context, service string, start, end int64) (storage.ServiceSummary, error) {
	result := storage.ServiceSummary{Service: service, StartNS: start, EndNS: end}
	var known bool
	var recent []byte
	err := s.pool.QueryRow(ctx, `
        WITH requests AS (
            SELECT trace_id, MIN(start_time_ns) AS start_ns,
                (MAX(end_time_ns) - MIN(start_time_ns))::double precision / 1000000 AS duration_ms,
                bool_or(status = 'ERROR') AS failed
            FROM spans
            WHERE service_name = $1 AND start_time_ns >= $2 AND start_time_ns < $3
            GROUP BY trace_id
        ), recent AS (
            SELECT trace_id, start_ns, duration_ms FROM requests WHERE failed
            ORDER BY start_ns DESC, trace_id DESC LIMIT 10
        )
        SELECT EXISTS (SELECT 1 FROM spans WHERE service_name = $1),
            count(*), count(*) FILTER (WHERE failed),
            COALESCE(percentile_cont(0.50) WITHIN GROUP (ORDER BY duration_ms), 0),
            COALESCE(percentile_cont(0.95) WITHIN GROUP (ORDER BY duration_ms), 0),
            COALESCE(percentile_cont(0.99) WITHIN GROUP (ORDER BY duration_ms), 0),
            COALESCE((SELECT jsonb_agg(jsonb_build_object('trace_id', trace_id,
                'start_time_ns', start_ns, 'duration_ms', duration_ms) ORDER BY start_ns DESC, trace_id DESC)
                FROM recent), '[]'::jsonb)
        FROM requests
    `, service, start, end).Scan(&known, &result.RequestCount, &result.ErrorCount,
		&result.Latency.P50MS, &result.Latency.P95MS, &result.Latency.P99MS, &recent)
	if err != nil {
		return result, fmt.Errorf("read service summary: %w", err)
	}
	if !known {
		return result, storage.ErrNotFound
	}
	if result.RequestCount > 0 {
		result.ErrorRate = float64(result.ErrorCount) / float64(result.RequestCount)
	}
	if err := json.Unmarshal(recent, &result.RecentFailures); err != nil {
		return result, fmt.Errorf("decode recent failures: %w", err)
	}
	return result, nil
}

func (s *Store) QueryReady(ctx context.Context) error {
	var ready bool
	if err := s.pool.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version = 5)").Scan(&ready); err != nil {
		return err
	}
	if !ready {
		return errors.New("query schema is not ready")
	}
	return nil
}

func (s *Store) PersistInvestigation(ctx context.Context, traceID string, evidence, report []byte) (string, error) {
	var id string
	err := s.pool.QueryRow(ctx, `INSERT INTO investigations(id,trace_id,status,evidence,report,summary)
		VALUES(gen_random_uuid(),$1,'complete',$2::jsonb,$3::jsonb,$4) RETURNING id::text`, traceID, evidence, report, extractSummary(report)).Scan(&id)
	if err != nil {
		return "", fmt.Errorf("persist investigation: %w", err)
	}
	return id, nil
}

func extractSummary(raw []byte) string {
	var r struct {
		Summary string `json:"summary"`
	}
	_ = json.Unmarshal(raw, &r)
	return r.Summary
}

func (s *Store) Investigation(ctx context.Context, id string) ([]byte, []byte, error) {
	var evidence, report []byte
	err := s.pool.QueryRow(ctx, `SELECT evidence,report FROM investigations WHERE id=$1::uuid`, id).Scan(&evidence, &report)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil, storage.ErrNotFound
	}
	return evidence, report, err
}

func (s *Store) RecentIncidents(ctx context.Context, limit int) ([]storage.IncidentSummary, error) {
	rows, err := s.pool.Query(ctx, `SELECT id::text, trace_id, COALESCE(summary,'') FROM investigations ORDER BY created_at DESC, id DESC LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[storage.IncidentSummary])
}

func (s *Store) Overview(ctx context.Context, since int64) (storage.Overview, error) {
	var result storage.Overview
	err := s.pool.QueryRow(ctx, `SELECT count(*),
	    (SELECT count(DISTINCT service_name) FROM spans), (SELECT count(*) FROM investigations),
	    count(*) FILTER (WHERE start_time_ns >= $1),
	    count(*) FILTER (WHERE start_time_ns >= $1 AND error_count > 0)
	    FROM traces`, since).Scan(&result.TraceCount, &result.ServiceCount, &result.IncidentCount, &result.RecentTraces, &result.RecentErrors)
	return result, err
}
