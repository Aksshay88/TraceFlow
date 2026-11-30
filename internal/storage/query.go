package storage

import "errors"

var (
	ErrNotFound   = errors.New("record not found")
	ErrQueryLimit = errors.New("query exceeded a result or scan limit")
)

type TraceSummary struct {
	TraceID       string  `json:"trace_id"`
	Status        string  `json:"status"`
	RootService   *string `json:"root_service"`
	RootOperation *string `json:"root_operation"`
	StartNS       int64   `json:"start_time_ns"`
	EndNS         int64   `json:"end_time_ns"`
	DurationMS    float64 `json:"duration_ms"`
	SpanCount     int     `json:"span_count"`
	ErrorCount    int     `json:"error_count"`
}

type TraceFilter struct {
	Service, Status string
	StartNS, EndNS  *int64
	MinDurationMS   float64
	After           *TraceCursor
	Limit           int
}

type TraceCursor struct {
	StartNS int64
	TraceID string
}

type LogCursor struct {
	TimeNS  int64
	EventID string
}

type ServiceSummary struct {
	Service        string          `json:"service"`
	StartNS        int64           `json:"start_time_ns"`
	EndNS          int64           `json:"end_time_ns"`
	RequestCount   int64           `json:"request_count"`
	ErrorCount     int64           `json:"error_count"`
	ErrorRate      float64         `json:"error_rate"`
	Latency        Latency         `json:"latency"`
	RecentFailures []FailedRequest `json:"recent_failures"`
}

type Latency struct {
	P50MS float64 `json:"p50_ms"`
	P95MS float64 `json:"p95_ms"`
	P99MS float64 `json:"p99_ms"`
}

type FailedRequest struct {
	TraceID    string  `json:"trace_id"`
	StartNS    int64   `json:"start_time_ns"`
	DurationMS float64 `json:"duration_ms"`
}

type IncidentSummary struct {
	ID      string `json:"id"`
	TraceID string `json:"trace_id"`
	Summary string `json:"summary"`
}

type Overview struct {
	TraceCount    int64 `json:"trace_count"`
	ServiceCount  int64 `json:"service_count"`
	IncidentCount int64 `json:"incident_count"`
	RecentTraces  int64 `json:"recent_traces"`
	RecentErrors  int64 `json:"recent_errors"`
}

type ServiceVersion struct {
	Service string `json:"service"`
	Version string `json:"version"`
}

type EndpointSample struct {
	Version  string  `json:"version"`
	Endpoint string  `json:"endpoint"`
	Requests int64   `json:"requests"`
	Errors   int64   `json:"errors"`
	P95MS    float64 `json:"p95_ms"`
	TraceID  string  `json:"trace_id"`
	SpanID   string  `json:"span_id"`
}

// Dependency is an observed cross-service span relationship in the time window.
type Dependency struct {
	Source   string `json:"source"`
	Target   string `json:"target"`
	Relation string `json:"relation"`
	Count    int64  `json:"count"`
	Errors   int64  `json:"errors"`
	TraceID  string `json:"trace_id"`
	SpanID   string `json:"span_id"`
}

type FailureCluster struct {
	Service     string `json:"service"`
	Operation   string `json:"operation"`
	ErrorSource string `json:"error_source"`
	ErrorValue  string `json:"error_value"`
	TraceCount  int64  `json:"trace_count"`
	FirstSeenNS int64  `json:"first_seen_ns"`
	LastSeenNS  int64  `json:"last_seen_ns"`
	TraceID     string `json:"trace_id"`
	SpanID      string `json:"span_id"`
}
