// Package query serves the TraceFlow HTTP API.
package query

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"traceflow/internal/correlation"
	"traceflow/internal/investigator"
	"traceflow/internal/storage"
	"traceflow/internal/storage/duckdb"
	"traceflow/internal/storage/parquet"
	"traceflow/internal/telemetry"
)

type Store interface {
	FailureClusters(context.Context, int64, int64) ([]storage.FailureCluster, error)
	Dependencies(context.Context, int64, int64) ([]storage.Dependency, error)
	ReleaseVersions(context.Context, int64, int64) ([]storage.ServiceVersion, error)
	ReleaseEndpoints(context.Context, string, string, string, int64, int64) ([]storage.EndpointSample, error)
	SearchTraces(context.Context, storage.TraceFilter) ([]storage.TraceSummary, error)
	TraceSummary(context.Context, string) (storage.TraceSummary, error)
	TraceDetails(context.Context, string) (storage.TraceSummary, []telemetry.Envelope, error)
	ListServices(context.Context, string, int) ([]string, error)
	ServiceSummary(context.Context, string, int64, int64) (storage.ServiceSummary, error)
	Overview(context.Context, int64) (storage.Overview, error)
	RecentIncidents(context.Context, int) ([]storage.IncidentSummary, error)
	QueryReady(context.Context) error
	PersistInvestigation(context.Context, string, []byte, []byte) (string, error)
	Investigation(context.Context, string) ([]byte, []byte, error)
}

type LogStore interface {
	TraceLogsPage(context.Context, string, string, duckdb.Window, *storage.LogCursor, int) ([]parquet.Row, error)
	Ping(context.Context) error
}

const (
	queryTimeout = 6 * time.Second
	readyTimeout = 2 * time.Second
	maxQueries   = 16
)

type server struct {
	store    Store
	logs     LogStore
	logger   *slog.Logger
	origins  map[string]bool
	slots    chan struct{}
	provider investigator.Provider
}

type endpoint func(*http.Request) (any, error)

//go:embed openapi.json
var openAPI []byte

func New(store Store, logs LogStore, origins []string, logger *slog.Logger, providers ...investigator.Provider) http.Handler {
	s := &server{store: store, logs: logs, logger: logger, origins: make(map[string]bool), slots: make(chan struct{}, maxQueries)}
	if len(providers) > 0 {
		s.provider = providers[0]
	}
	for _, origin := range origins {
		s.origins[origin] = true
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", s.route(0, s.health))
	mux.HandleFunc("/readyz", s.route(readyTimeout, s.ready))
	mux.HandleFunc("/openapi.json", s.route(0, func(*http.Request) (any, error) { return json.RawMessage(openAPI), nil }))
	mux.HandleFunc("/api/v1/traces", s.route(queryTimeout, s.searchTraces))
	mux.HandleFunc("/api/v1/traces/{trace_id}", s.route(queryTimeout, s.traceDetails))
	mux.HandleFunc("/api/v1/traces/{trace_id}/logs", s.route(queryTimeout, s.traceLogs))
	mux.HandleFunc("/api/v1/incidents", s.route(queryTimeout, s.createIncident))
	mux.HandleFunc("/api/v1/overview", s.route(queryTimeout, func(r *http.Request) (any, error) {
		if _, err := params(r); err != nil {
			return nil, err
		}
		return s.store.Overview(r.Context(), time.Now().Add(-time.Hour).UnixNano())
	}))
	mux.HandleFunc("/api/v1/incidents/clusters", s.route(queryTimeout, s.failureClusters))
	mux.HandleFunc("/api/v1/incidents/recent", s.route(queryTimeout, s.recentIncidents))
	mux.HandleFunc("/api/v1/incidents/{incident_id}", s.route(queryTimeout, s.getIncident))
	mux.HandleFunc("/api/v1/dependencies", s.route(queryTimeout, s.dependencies))
	mux.HandleFunc("/api/v1/releases", s.route(queryTimeout, s.releaseVersions))
	mux.HandleFunc("/api/v1/releases/compare", s.route(queryTimeout, s.releaseComparison))
	mux.HandleFunc("/api/v1/services", s.route(queryTimeout, s.listServices))
	mux.HandleFunc("/api/v1/services/{service}/summary", s.route(queryTimeout, s.serviceSummary))
	mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) {
		writeError(w, failure(http.StatusNotFound, "not_found", "endpoint not found"))
	})
	return mux
}

func (s *server) route(timeout time.Duration, run endpoint) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Add("Vary", "Origin")
		origin := r.Header.Get("Origin")
		allowed := s.origins[origin]
		if allowed {
			w.Header().Set("Access-Control-Allow-Origin", origin)
		}
		method := http.MethodGet
		if r.Pattern == "/api/v1/incidents" {
			method = http.MethodPost
		}
		if r.Method == http.MethodOptions {
			w.Header().Add("Vary", "Access-Control-Request-Method")
			w.Header().Add("Vary", "Access-Control-Request-Headers")
			if !allowed || r.Header.Get("Access-Control-Request-Method") != method {
				writeError(w, failure(http.StatusForbidden, "cors_denied", "CORS preflight denied"))
				return
			}
			w.Header().Set("Access-Control-Allow-Methods", method)
			w.Header().Set("Access-Control-Allow-Headers", "Accept, Content-Type")
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if r.Method != method {
			w.Header().Set("Allow", method+", OPTIONS")
			writeError(w, failure(http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed for endpoint"))
			return
		}
		if method == http.MethodPost && origin != "" && !allowed {
			writeError(w, failure(http.StatusForbidden, "cors_denied", "request origin is not allowed"))
			return
		}
		if timeout == queryTimeout {
			select {
			case s.slots <- struct{}{}:
				defer func() { <-s.slots }()
			default:
				writeError(w, failure(http.StatusServiceUnavailable, "busy", "query capacity is full"))
				return
			}
		}
		if timeout > 0 {
			ctx, cancel := context.WithTimeout(r.Context(), timeout)
			defer cancel()
			r = r.WithContext(ctx)
		}
		value, err := run(r)
		if errors.Is(r.Context().Err(), context.Canceled) {
			return
		}
		if err == nil {
			err = r.Context().Err()
		}
		if err != nil {
			s.respondError(w, r, err)
			return
		}
		status := http.StatusOK
		if method == http.MethodPost {
			status = http.StatusCreated
		}
		writeJSON(w, status, value)
	}
}

type apiError struct {
	status  int
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (e *apiError) Error() string { return e.Message }

func failure(status int, code, message string) *apiError {
	return &apiError{status: status, Code: code, Message: message}
}

func invalid(message string) *apiError {
	return failure(http.StatusBadRequest, "invalid_request", message)
}

func (s *server) respondError(w http.ResponseWriter, r *http.Request, err error) {
	var apiErr *apiError
	switch {
	case errors.As(err, &apiErr):
	case errors.Is(err, storage.ErrNotFound), errors.Is(err, correlation.ErrTraceNotFound):
		apiErr = failure(http.StatusNotFound, "not_found", "trace, service, or incident not found")
	case errors.Is(err, storage.ErrQueryLimit):
		apiErr = failure(http.StatusUnprocessableEntity, "query_limit", "query exceeds a scan or result limit")
	case errors.Is(err, context.DeadlineExceeded), errors.Is(r.Context().Err(), context.DeadlineExceeded):
		apiErr = failure(http.StatusGatewayTimeout, "timeout", "query timed out")
	default:
		s.logger.Error("query failed", "endpoint", r.Pattern, "error", err)
		apiErr = failure(http.StatusInternalServerError, "internal_error", "could not complete query")
	}
	writeError(w, apiErr)
}

func writeError(w http.ResponseWriter, err *apiError) {
	writeJSON(w, err.status, struct {
		Error *apiError `json:"error"`
	}{Error: err})
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

type healthResponse struct {
	Status string `json:"status"`
}

func (*server) health(*http.Request) (any, error) {
	return healthResponse{Status: "ok"}, nil
}

func (s *server) ready(r *http.Request) (any, error) {
	if err := s.store.QueryReady(r.Context()); err != nil {
		return nil, failure(http.StatusServiceUnavailable, "not_ready", "PostgreSQL query schema is unavailable")
	}
	if err := s.logs.Ping(r.Context()); err != nil {
		return nil, failure(http.StatusServiceUnavailable, "not_ready", "DuckDB is unavailable")
	}
	return healthResponse{Status: "ready"}, nil
}
