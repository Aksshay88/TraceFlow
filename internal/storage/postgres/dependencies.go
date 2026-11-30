package postgres

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"traceflow/internal/storage"
)

// Dependencies uses the most recent revision of each persisted span.
// Parent edges point from the parent to the child. Link edges point from the
// span carrying the link to its target; a link does not imply a call direction.
func (s *Store) Dependencies(ctx context.Context, start, end int64) ([]storage.Dependency, error) {
	rows, err := s.pool.Query(ctx, `
		WITH selected AS (
			SELECT trace_id, span_id, parent_span_id, service_name, status, start_time_ns, envelope
			FROM spans WHERE start_time_ns >= $1 AND start_time_ns < $2
		), edges AS (
			SELECT parent.service_name AS source, child.service_name AS target,
				'parent'::text AS relation, child.status AS status,
				child.trace_id, child.span_id, child.start_time_ns
			FROM selected child JOIN spans parent
				ON parent.trace_id = child.trace_id AND parent.span_id = child.parent_span_id
			WHERE parent.service_name <> child.service_name
			UNION ALL
			SELECT linked.service_name, target.service_name, 'link'::text,
				linked.status, linked.trace_id, linked.span_id, linked.start_time_ns
			FROM selected linked
			CROSS JOIN LATERAL jsonb_array_elements(
				CASE WHEN jsonb_typeof(linked.envelope->'span_links') = 'array'
				THEN linked.envelope->'span_links' ELSE '[]'::jsonb END
			) link
			JOIN spans target ON target.trace_id = link->>'trace_id'
				AND target.span_id = link->>'span_id'
			WHERE linked.service_name <> target.service_name
		), ranked AS (
			SELECT *, row_number() OVER (PARTITION BY source,target,relation
				ORDER BY (status = 'ERROR') DESC, start_time_ns DESC, trace_id, span_id) AS example
			FROM edges
		)
		SELECT source,target,relation,count(*),count(*) FILTER (WHERE status = 'ERROR'),
			min(trace_id) FILTER (WHERE example=1), min(span_id) FILTER (WHERE example=1)
		FROM ranked GROUP BY source,target,relation ORDER BY source,target,relation LIMIT 501`, start, end)
	if err != nil {
		return nil, fmt.Errorf("query dependencies: %w", err)
	}
	result, err := pgx.CollectRows(rows, pgx.RowToStructByPos[storage.Dependency])
	if err != nil {
		return nil, fmt.Errorf("read dependencies: %w", err)
	}
	if len(result) > 500 {
		return nil, storage.ErrQueryLimit
	}
	if result == nil {
		result = []storage.Dependency{}
	}
	return result, nil
}
