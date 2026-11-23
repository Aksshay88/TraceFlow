package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"

	"github.com/jackc/pgx/v5"

	"traceflow/internal/storage"
	"traceflow/internal/telemetry"
)

// SpansByTraceID reads a single snapshot of a trace's latest span envelopes.
func (s *Store) SpansByTraceID(ctx context.Context, traceID string) ([]telemetry.Envelope, error) {
	return readSpans(ctx, s.pool, traceID, 0, 0)
}

type spanQuerier interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}

func readSpans(ctx context.Context, db spanQuerier, traceID string, maxSpans int64, maxBytes int) ([]telemetry.Envelope, error) {
	var limit *int64
	if maxSpans > 0 {
		withLookahead := maxSpans + 1
		limit = &withLookahead
	}
	rows, err := db.Query(ctx, "SELECT envelope FROM spans WHERE trace_id = $1 LIMIT $2", traceID, limit)
	if err != nil {
		return nil, fmt.Errorf("query trace spans: %w", err)
	}
	defer rows.Close()

	var spans []telemetry.Envelope
	var bytesRead int
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return nil, fmt.Errorf("read span envelope: %w", err)
		}
		bytesRead += len(raw)
		if (maxSpans > 0 && int64(len(spans)) >= maxSpans) || (maxBytes > 0 && bytesRead > maxBytes) {
			return nil, storage.ErrQueryLimit
		}
		var span telemetry.Envelope
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.UseNumber()
		if err := decoder.Decode(&span); err != nil {
			return nil, fmt.Errorf("decode stored span: %w", err)
		}
		spans = append(spans, span)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate trace spans: %w", err)
	}
	return spans, nil
}
