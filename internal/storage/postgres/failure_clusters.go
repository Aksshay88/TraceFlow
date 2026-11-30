package postgres

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"traceflow/internal/storage"
)

// FailureClusters reads the latest revision of each failed span. Choose one
// recorded signature per span so retries and multiple exception events cannot
// increase a group's distinct trace count.
func (s *Store) FailureClusters(ctx context.Context, start, end int64) ([]storage.FailureCluster, error) {
	rows, err := s.pool.Query(ctx, `
		WITH failures AS (
			SELECT service_name, operation, trace_id, span_id, end_time_ns,
				coalesce(signature.source, 'unspecified') AS source,
				coalesce(signature.value, '') AS value
			FROM spans s
			LEFT JOIN LATERAL (
				SELECT source, btrim(raw #>> '{}', E' \t\r\n') AS value
				FROM (VALUES
					(1, 'rpc.response.status_code', attributes->'rpc.response.status_code'),
					(2, 'rpc.grpc.status_code', attributes->'rpc.grpc.status_code'),
					(3, 'exception.type', (
						SELECT event->'attributes'->'exception.type'
						FROM jsonb_array_elements(CASE WHEN jsonb_typeof(s.envelope->'events') = 'array'
							THEN s.envelope->'events' ELSE '[]'::jsonb END)
							WITH ORDINALITY AS e(event, position)
						WHERE event->>'name' = 'exception'
							AND jsonb_typeof(event->'attributes'->'exception.type') = 'string'
							AND btrim(event->'attributes'->>'exception.type', E' \t\r\n') <> ''
						ORDER BY position LIMIT 1
					)),
					(4, 'error.type', attributes->'error.type'),
					(5, 'status_message', envelope->'status_message'),
					(6, 'http.response.status_code', attributes->'http.response.status_code'),
					(7, 'http.status_code', attributes->'http.status_code')
				) AS candidates(priority, source, raw)
				WHERE jsonb_typeof(raw) IN ('string','number')
					AND btrim(raw #>> '{}', E' \t\r\n') <> ''
					AND (source NOT LIKE 'rpc.%' OR upper(btrim(raw #>> '{}', E' \t\r\n')) NOT IN ('0','OK'))
					AND (source NOT LIKE 'http.%' OR btrim(raw #>> '{}', E' \t\r\n') ~ '^[45][0-9]{2}$')
				ORDER BY priority LIMIT 1
			) AS signature ON true
			WHERE status = 'ERROR' AND end_time_ns >= $1 AND end_time_ns < $2
		), ranked AS (
			SELECT *, row_number() OVER (
				PARTITION BY service_name, operation, source, value
				ORDER BY end_time_ns DESC, trace_id, span_id
			) AS example FROM failures
		)
		SELECT service_name, operation, source, value, count(DISTINCT trace_id) AS affected,
			min(end_time_ns), max(end_time_ns) AS latest,
			min(trace_id) FILTER (WHERE example=1), min(span_id) FILTER (WHERE example=1)
		FROM ranked GROUP BY service_name, operation, source, value
		ORDER BY affected DESC, latest DESC, service_name, operation, source, value LIMIT 100`, start, end)
	if err != nil {
		return nil, fmt.Errorf("query failure clusters: %w", err)
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[storage.FailureCluster])
}
