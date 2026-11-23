package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"

	"traceflow/internal/telemetry"
)

// SpansByTraceID reads a single snapshot of a trace's latest span envelopes.
func (s *Store) SpansByTraceID(ctx context.Context, traceID string) ([]telemetry.Envelope, error) {
	rows, err := s.pool.Query(ctx, "SELECT envelope FROM spans WHERE trace_id = $1", traceID)
	if err != nil {
		return nil, fmt.Errorf("query trace spans: %w", err)
	}
	defer rows.Close()

	var spans []telemetry.Envelope
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return nil, fmt.Errorf("read span envelope: %w", err)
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
