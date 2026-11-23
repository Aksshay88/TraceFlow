package query

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"strconv"
	"time"

	"traceflow/internal/correlation"
	"traceflow/internal/storage"
	"traceflow/internal/storage/duckdb"
	"traceflow/internal/telemetry"
)

type page[T any] struct {
	Items      []T    `json:"items"`
	NextCursor string `json:"next_cursor,omitempty"`
}

func paginate[T any](items []T, limit int, cursor func(T) string) page[T] {
	result := page[T]{Items: items}
	if items == nil {
		result.Items = []T{}
	}
	if len(items) > limit {
		result.Items = items[:limit]
		result.NextCursor = cursor(items[limit-1])
	}
	return result
}

func (s *server) searchTraces(r *http.Request) (any, error) {
	values, err := params(r, "service", "status", "start_time", "end_time", "min_duration_ms", "limit", "cursor")
	if err != nil {
		return nil, err
	}
	limit, err := pageLimit(values)
	if err != nil {
		return nil, err
	}
	start, end, err := timeBounds(values)
	if err != nil {
		return nil, err
	}
	filter := storage.TraceFilter{
		Service: values.Get("service"), Status: values.Get("status"), StartNS: start, EndNS: end, Limit: limit + 1,
	}
	if filter.Service != "" && !validService(filter.Service) {
		return nil, invalid("invalid service name")
	}
	switch filter.Status {
	case "", "OK", "ERROR", "UNSET":
	default:
		return nil, invalid("status must be OK, ERROR, or UNSET")
	}
	if raw := values.Get("min_duration_ms"); raw != "" {
		duration, err := strconv.ParseFloat(raw, 64)
		if err != nil || duration < 0 || math.IsNaN(duration) || math.IsInf(duration, 0) {
			return nil, invalid("min_duration_ms must be a finite nonnegative number")
		}
		filter.MinDurationMS = duration
	}
	if cursor := values.Get("cursor"); cursor != "" {
		ns, id, err := readPosition(cursor, telemetry.ValidTraceID)
		if err != nil {
			return nil, err
		}
		filter.After = &storage.TraceCursor{StartNS: ns, TraceID: id}
	}
	items, err := s.store.SearchTraces(r.Context(), filter)
	if err != nil {
		return nil, err
	}
	return paginate(items, limit, func(item storage.TraceSummary) string { return encodePosition(item.StartNS, item.TraceID) }), nil
}

type detailResponse struct {
	Trace storage.TraceSummary `json:"trace"`
	Graph *correlation.Graph   `json:"graph"`
}

func (s *server) traceDetails(r *http.Request) (any, error) {
	if _, err := params(r); err != nil {
		return nil, err
	}
	traceID := r.PathValue("trace_id")
	if !telemetry.ValidTraceID(traceID) {
		return nil, invalid("invalid trace ID")
	}
	summary, spans, err := s.store.TraceDetails(r.Context(), traceID)
	if err != nil {
		return nil, err
	}
	graph, err := correlation.Build(traceID, spans)
	if err != nil {
		return nil, err
	}
	return detailResponse{Trace: summary, Graph: graph}, nil
}

type traceLog struct {
	EventID  string          `json:"event_id"`
	TimeNS   int64           `json:"time_ns"`
	Service  string          `json:"service_name"`
	Envelope json.RawMessage `json:"envelope"`
}

func (s *server) traceLogs(r *http.Request) (any, error) {
	values, err := params(r, "start_time", "end_time", "limit", "cursor")
	if err != nil {
		return nil, err
	}
	traceID := r.PathValue("trace_id")
	if !telemetry.ValidTraceID(traceID) {
		return nil, invalid("invalid trace ID")
	}
	limit, err := pageLimit(values)
	if err != nil {
		return nil, err
	}
	start, end, err := timeBounds(values)
	if err != nil {
		return nil, err
	}
	var after *storage.LogCursor
	if cursor := values.Get("cursor"); cursor != "" {
		ns, id, err := readPosition(cursor, telemetry.ValidLogEventID)
		if err != nil {
			return nil, err
		}
		after = &storage.LogCursor{TimeNS: ns, EventID: id}
	}
	summary, err := s.store.TraceSummary(r.Context(), traceID)
	if err != nil {
		return nil, err
	}
	const padding = int64(5 * time.Minute)
	window := duckdb.Window{
		StartNS: max(0, summary.StartNS-padding),
		EndNS:   summary.EndNS + min(padding, math.MaxInt64-summary.EndNS),
	}
	if start != nil {
		window.StartNS = *start
	}
	if end != nil {
		window.EndNS = *end
	}
	if window.StartNS >= window.EndNS {
		return nil, invalid("start_time must precede end_time")
	}
	rows, err := s.logs.TraceLogsPage(r.Context(), traceID, window, after, limit+1)
	if err != nil {
		return nil, err
	}
	// Check the response budget without counting the pagination lookahead.
	const maxLogBytes = 8 << 20
	items := make([]traceLog, 0, len(rows))
	bytes := 0
	for i, row := range rows {
		if i < limit {
			bytes += len(row.EnvelopeJSON)
			if bytes > maxLogBytes {
				return nil, storage.ErrQueryLimit
			}
		}
		raw := json.RawMessage(row.EnvelopeJSON)
		if !json.Valid(raw) {
			return nil, errors.New("invalid stored log envelope")
		}
		items = append(items, traceLog{EventID: row.EventID, TimeNS: row.TimeNS,
			Service: row.ServiceName, Envelope: raw})
	}
	return paginate(items, limit, func(item traceLog) string { return encodePosition(item.TimeNS, item.EventID) }), nil
}

func (s *server) listServices(r *http.Request) (any, error) {
	values, err := params(r, "limit", "cursor")
	if err != nil {
		return nil, err
	}
	limit, err := pageLimit(values)
	if err != nil {
		return nil, err
	}
	var after string
	if cursor := values.Get("cursor"); cursor != "" {
		if len(cursor) > 342 {
			return nil, invalid("invalid cursor")
		}
		raw, err := base64.RawURLEncoding.DecodeString(cursor)
		if err != nil || !validService(string(raw)) {
			return nil, invalid("invalid cursor")
		}
		after = string(raw)
	}
	items, err := s.store.ListServices(r.Context(), after, limit+1)
	if err != nil {
		return nil, err
	}
	return paginate(items, limit, func(service string) string {
		return base64.RawURLEncoding.EncodeToString([]byte(service))
	}), nil
}

func (s *server) serviceSummary(r *http.Request) (any, error) {
	values, err := params(r, "start_time", "end_time")
	if err != nil {
		return nil, err
	}
	service := r.PathValue("service")
	if !validService(service) {
		return nil, invalid("invalid service name")
	}
	start, end, err := timeBounds(values)
	if err != nil {
		return nil, err
	}
	endNS := time.Now().UnixNano()
	if end != nil {
		endNS = *end
	}
	startNS := max(0, endNS-int64(time.Hour))
	if start != nil {
		startNS = *start
	}
	if startNS >= endNS {
		return nil, invalid("start_time must precede end_time")
	}
	return s.store.ServiceSummary(r.Context(), service, startNS, endNS)
}
