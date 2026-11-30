// Package duckdb queries the immutable Parquet files registered in PostgreSQL.
package duckdb

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	_ "github.com/duckdb/duckdb-go/v2"

	"traceflow/internal/storage"
	"traceflow/internal/storage/parquet"
	"traceflow/internal/telemetry"
)

const (
	maxFiles    = 512
	maxRows     = 1000
	concurrency = 2
	timeout     = 5 * time.Second
)

type Catalog interface {
	ParquetPaths(context.Context, storage.FileFilter) ([]string, error)
}

type Engine struct {
	db      *sql.DB
	root    string
	catalog Catalog
	slots   chan struct{}
}

type Window struct {
	StartNS, EndNS int64
}

type ServiceErrors struct {
	Service       string
	Spans, Errors int64
}

type ServiceLatency struct {
	Service             string
	Spans               int64
	P50NS, P95NS, P99NS float64
}

func Open(directory string, catalog Catalog) (*Engine, error) {
	if strings.TrimSpace(directory) == "" {
		return nil, errors.New("Parquet directory is required")
	}
	root, err := filepath.Abs(directory)
	if err != nil {
		return nil, err
	}
	root, err = filepath.EvalSymlinks(root)
	if err != nil {
		return nil, err
	}
	if strings.ContainsAny(root, "*?[]") {
		return nil, errors.New("Parquet directory cannot contain DuckDB glob characters")
	}
	db, err := sql.Open("duckdb", "?memory_limit=256MB&threads=2&autoinstall_known_extensions=false&autoload_known_extensions=false")
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(concurrency)
	return &Engine{db: db, root: root, catalog: catalog, slots: make(chan struct{}, concurrency)}, nil
}

func (e *Engine) Close() error { return e.db.Close() }

func (e *Engine) Ping(ctx context.Context) error { return e.db.PingContext(ctx) }

func (e *Engine) ErrorsByService(ctx context.Context, window Window) ([]ServiceErrors, error) {
	return selectRows(ctx, e, window, telemetry.SignalSpan, "", "", `
		SELECT service_name, count(*), count(*) FILTER (WHERE status = 'ERROR')
		FROM read_parquet(%s, hive_partitioning=false)
		WHERE time_ns >= ? AND time_ns < ? AND signal_type = 'span'
		GROUP BY service_name ORDER BY service_name LIMIT 1001
	`, nil, func(rows *sql.Rows, result *ServiceErrors) error {
		return rows.Scan(&result.Service, &result.Spans, &result.Errors)
	})
}

func (e *Engine) LatencyByService(ctx context.Context, window Window) ([]ServiceLatency, error) {
	return selectRows(ctx, e, window, telemetry.SignalSpan, "", "", `
		SELECT service_name, count(*),
		    quantile_cont(duration_ns, 0.50), quantile_cont(duration_ns, 0.95), quantile_cont(duration_ns, 0.99)
		FROM read_parquet(%s, hive_partitioning=false)
		WHERE time_ns >= ? AND time_ns < ? AND signal_type = 'span'
		GROUP BY service_name ORDER BY service_name LIMIT 1001
	`, nil, func(rows *sql.Rows, result *ServiceLatency) error {
		return rows.Scan(&result.Service, &result.Spans, &result.P50NS, &result.P95NS, &result.P99NS)
	})
}

func (e *Engine) TraceLogs(ctx context.Context, traceID string, window Window, limit int) ([]parquet.Row, error) {
	return e.TraceLogsPage(ctx, traceID, "", window, nil, limit)
}

func (e *Engine) TraceLogsPage(ctx context.Context, traceID, spanID string, window Window, after *storage.LogCursor, limit int) ([]parquet.Row, error) {
	if !telemetry.ValidTraceID(traceID) {
		return nil, errors.New("invalid trace ID")
	}
	return e.events(ctx, window, telemetry.SignalLog, "", traceID, spanID, after, limit)
}

func (e *Engine) IncidentWindow(ctx context.Context, window Window, limit int) ([]parquet.Row, error) {
	return e.events(ctx, window, "", "", "", "", nil, limit)
}

func (e *Engine) ServiceTimeline(ctx context.Context, service string, window Window, limit int) ([]parquet.Row, error) {
	if strings.TrimSpace(service) == "" {
		return nil, errors.New("service name is required")
	}
	return e.events(ctx, window, "", service, "", "", nil, limit)
}

func (e *Engine) events(ctx context.Context, window Window, signal, service, traceID, spanID string, after *storage.LogCursor, limit int) ([]parquet.Row, error) {
	if limit < 1 || limit > maxRows {
		return nil, fmt.Errorf("row limit must be between 1 and %d", maxRows)
	}
	afterTime, afterID := int64(-1), ""
	if after != nil {
		afterTime, afterID = after.TimeNS, after.EventID
	}
	return selectRows(ctx, e, window, signal, service, traceID, `
		SELECT event_id, signal_type, service_name, trace_id, span_id, time_ns,
		    duration_ns, status, operation, severity_number, severity_text, envelope_json
		FROM read_parquet(%s, hive_partitioning=false)
		WHERE time_ns >= ? AND time_ns < ?
		  AND (? = '' OR signal_type = ?)
		  AND (? = '' OR service_name = ?)
		  AND (? = '' OR trace_id = ?)
		  AND (? = '' OR span_id = ?)
		  AND (time_ns > ? OR (time_ns = ? AND event_id > ?))
		ORDER BY time_ns, event_id LIMIT ?
	`, []any{signal, signal, service, service, traceID, traceID, spanID, spanID, afterTime, afterTime, afterID, limit}, func(rows *sql.Rows, row *parquet.Row) error {
		return rows.Scan(&row.EventID, &row.SignalType, &row.ServiceName, &row.TraceID, &row.SpanID, &row.TimeNS,
			&row.DurationNS, &row.Status, &row.Operation, &row.SeverityNumber, &row.SeverityText, &row.EnvelopeJSON)
	})
}

// selectRows uses only fixed SQL templates owned by this package. Both
// manifest-resolved filenames and query filters are bound as parameters.
func selectRows[T any](ctx context.Context, e *Engine, window Window, signal, service, traceID, query string, filters []any, scan func(*sql.Rows, *T) error) ([]T, error) {
	if window.StartNS < 0 || window.EndNS <= window.StartNS {
		return nil, errors.New("query window must have a nonnegative start and a later end")
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	select {
	case e.slots <- struct{}{}:
		defer func() { <-e.slots }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	paths, err := e.catalog.ParquetPaths(ctx, storage.FileFilter{
		Signal: signal, Service: service, TraceID: traceID, StartNS: window.StartNS, EndNS: window.EndNS, Limit: maxFiles + 1,
	})
	if err != nil {
		return nil, fmt.Errorf("list registered Parquet files: %w", err)
	}
	if len(paths) == 0 {
		return []T{}, nil
	}
	if len(paths) > maxFiles {
		return nil, fmt.Errorf("%w: query overlaps more than %d Parquet files", storage.ErrQueryLimit, maxFiles)
	}
	args := make([]any, 0, len(paths)+2+len(filters))
	for _, relative := range paths {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		path, err := storage.ResolveParquetPath(e.root, relative)
		if err != nil {
			return nil, err
		}
		args = append(args, path)
	}
	args = append(args, window.StartNS, window.EndNS)
	args = append(args, filters...)
	list := "[" + strings.Repeat("?,", len(paths)-1) + "?]"
	rows, err := e.db.QueryContext(ctx, fmt.Sprintf(query, list), args...)
	if err != nil {
		return nil, fmt.Errorf("query DuckDB Parquet files: %w", err)
	}
	defer rows.Close()
	result := make([]T, 0)
	for rows.Next() {
		var record T
		if err := scan(rows, &record); err != nil {
			return nil, fmt.Errorf("scan DuckDB result: %w", err)
		}
		if len(result) == maxRows {
			return nil, fmt.Errorf("%w: query returned more than %d rows", storage.ErrQueryLimit, maxRows)
		}
		result = append(result, record)
	}
	return result, rows.Err()
}
