package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"
	"traceflow/internal/storage"
)

// Only server spans count as requests. Each row in spans is the latest revision.
const versionedRequests = `envelope->>'kind' = 'SERVER'
	AND jsonb_typeof(resource_attributes->'service.version') = 'string'
	AND btrim(resource_attributes->>'service.version') <> ''`

func (s *Store) ReleaseVersions(ctx context.Context, start, end int64) ([]storage.ServiceVersion, error) {
	rows, err := s.pool.Query(ctx, `SELECT service_name, resource_attributes->>'service.version'
		FROM spans WHERE `+versionedRequests+` AND start_time_ns >= $1 AND start_time_ns < $2
		GROUP BY 1,2 ORDER BY 1, max(start_time_ns) DESC, 2 LIMIT 1001`, start, end)
	if err != nil {
		return nil, err
	}
	versions, err := pgx.CollectRows(rows, pgx.RowToStructByPos[storage.ServiceVersion])
	if len(versions) > 1000 {
		return nil, storage.ErrQueryLimit
	}
	return versions, err
}

func (s *Store) ReleaseEndpoints(ctx context.Context, service, baseline, candidate string, start, end int64) ([]storage.EndpointSample, error) {
	rows, err := s.pool.Query(ctx, `
		WITH requests AS (
			SELECT resource_attributes->>'service.version' AS version,
				CASE WHEN nullif(attributes->>'http.route','') IS NOT NULL THEN
					concat_ws(' ',coalesce(attributes->>'http.request.method',attributes->>'http.method'),attributes->>'http.route')
				ELSE operation END AS endpoint,
				(end_time_ns-start_time_ns)::double precision / 1e6 AS ms,
				status = 'ERROR' AS failed, trace_id, span_id
			FROM spans WHERE `+versionedRequests+` AND service_name=$1
				AND resource_attributes->>'service.version' IN ($2,$3)
				AND start_time_ns >= $4 AND start_time_ns < $5
		), ranked AS (
			SELECT *, row_number() OVER (PARTITION BY version,endpoint ORDER BY
				CASE WHEN version=$3 THEN failed ELSE NOT failed END DESC,
				ms DESC, trace_id, span_id) AS example FROM requests
		)
		SELECT version, endpoint, count(*), count(*) FILTER (WHERE failed),
			percentile_cont(0.95) WITHIN GROUP (ORDER BY ms),
			min(trace_id) FILTER (WHERE example=1), min(span_id) FILTER (WHERE example=1)
		FROM ranked GROUP BY version, endpoint ORDER BY endpoint,version LIMIT 1001`, service, baseline, candidate, start, end)
	if err != nil {
		return nil, err
	}
	samples, err := pgx.CollectRows(rows, pgx.RowToStructByPos[storage.EndpointSample])
	if len(samples) > 1000 {
		return nil, storage.ErrQueryLimit
	}
	return samples, err
}
