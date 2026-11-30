package query

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"traceflow/internal/storage"
	"traceflow/internal/storage/duckdb"
	"traceflow/internal/storage/parquet"
	"traceflow/internal/telemetry"
)

const exampleID = "01010101010101010101010101010101"

func TestValidationAndStructuredErrors(t *testing.T) {
	handler := testHandler(backend{}, nil)
	tests := []struct {
		path string
		want int
		code string
	}{
		{"/api/v1/traces?limit=101", 400, "invalid_request"},
		{"/api/v1/traces?limit=1&limit=2", 400, "invalid_request"},
		{"/api/v1/traces?offset=2", 400, "invalid_request"},
		{"/api/v1/traces?status=oops", 400, "invalid_request"},
		{"/api/v1/traces?min_duration_ms=NaN", 400, "invalid_request"},
		{"/api/v1/traces?min_duration_ms=Inf", 400, "invalid_request"},
		{"/api/v1/traces?start_time=yesterday", 400, "invalid_request"},
		{"/api/v1/traces?start_time=2300-01-01T00:00:00Z", 400, "invalid_request"},
		{"/api/v1/traces?cursor=invalid", 400, "invalid_request"},
		{"/api/v1/traces?limit=%GG", 400, "invalid_request"},
		{"/api/v1/traces/bad", 400, "invalid_request"},
		{"/api/v1/traces/" + exampleID + "/logs?cursor=bad", 400, "invalid_request"},
		{"/api/v1/services?cursor=?", 400, "invalid_request"},
		{"/api/v1/services/%00/summary", 400, "invalid_request"},
		{"/api/v1/services/payments/summary?start_time=2026-01-02T00:00:00Z&end_time=2026-01-01T00:00:00Z", 400, "invalid_request"},
		{"/api/v1/traces/" + exampleID, 404, "not_found"},
		{"/api/v1/traces/" + exampleID + "/logs", 404, "not_found"},
		{"/api/v1/services/payments/summary", 404, "not_found"},
		{"/api/v1/releases/compare?service=s&baseline=v1&candidate=v1", 400, "invalid_request"},
		{"/api/v1/releases/compare?service=s&baseline=v1", 400, "invalid_request"},
		{"/api/v1/releases?start_time=2020-01-01T00:00:00Z&end_time=2021-01-01T00:00:00Z", 400, "invalid_request"},
		{"/api/v1/dependencies?start_time=2021-01-01T00:00:00Z&end_time=2020-01-01T00:00:00Z", 400, "invalid_request"},
		{"/api/v1/incidents/clusters?start_time=2026-01-01T00:00:00Z&end_time=2026-01-09T00:00:00Z", 400, "invalid_request"},
		{"/api/v1/incidents/clusters?cursor=unused", 400, "invalid_request"},
		{"/does-not-exist", 404, "not_found"},
	}
	for _, tt := range tests {
		t.Run(tt.path, func(t *testing.T) {
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, tt.path, nil))
			checkError(t, response, tt.want, tt.code)
		})
	}
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/api/v1/traces", nil))
	checkError(t, response, 405, "method_not_allowed")
}

func TestRequestDeadlineReachedBackend(t *testing.T) {
	handler := testHandler(backend{search: func(ctx context.Context, _ storage.TraceFilter) ([]storage.TraceSummary, error) {
		if _, exists := ctx.Deadline(); !exists {
			t.Error("query has no deadline")
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}}, nil)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Millisecond)
	defer cancel()
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequestWithContext(ctx, http.MethodGet, "/api/v1/traces", nil))
	checkError(t, response, 504, "timeout")
}

func TestRequestCancellation(t *testing.T) {
	started, released := make(chan struct{}), make(chan struct{})
	handler := testHandler(backend{search: func(ctx context.Context, _ storage.TraceFilter) ([]storage.TraceSummary, error) {
		close(started)
		<-ctx.Done()
		close(released)
		return nil, ctx.Err()
	}}, nil)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequestWithContext(ctx, http.MethodGet, "/api/v1/traces", nil))
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("query did not start")
	}
	cancel()
	select {
	case <-released:
	case <-time.After(time.Second):
		t.Fatal("request cancellation did not reach the query")
	}
}

func TestQueryCapacityIsBounded(t *testing.T) {
	started := make(chan struct{}, maxQueries)
	handler := testHandler(backend{search: func(ctx context.Context, _ storage.TraceFilter) ([]storage.TraceSummary, error) {
		started <- struct{}{}
		<-ctx.Done()
		return nil, ctx.Err()
	}}, nil)
	ctx, cancel := context.WithCancel(t.Context())
	var requests sync.WaitGroup
	defer func() {
		cancel()
		requests.Wait()
	}()
	for range maxQueries {
		requests.Go(func() {
			handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequestWithContext(ctx, http.MethodGet, "/api/v1/traces", nil))
		})
	}
	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
	for range maxQueries {
		select {
		case <-started:
		case <-timer.C:
			t.Fatal("queries did not fill the available slots")
		}
	}
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/traces", nil))
	checkError(t, response, 503, "busy")
}

func TestCORS(t *testing.T) {
	handler := testHandler(backend{}, []string{"http://localhost:3000"})
	for _, origin := range []string{"http://localhost:3000", "http://localhost:3000.evil.test"} {
		for _, method := range []string{http.MethodGet, http.MethodOptions} {
			req := httptest.NewRequest(method, "/api/v1/services", nil)
			req.Header.Set("Origin", origin)
			req.Header.Set("Access-Control-Request-Method", "GET")
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, req)
			allowed := origin == "http://localhost:3000"
			if got := response.Header().Get("Access-Control-Allow-Origin"); (allowed && got != origin) || (!allowed && got != "") {
				t.Errorf("origin %s response header %q", origin, got)
			}
			if method == http.MethodOptions && allowed && response.Code != 204 {
				t.Errorf("allowed preflight status %d", response.Code)
			}
			if method == http.MethodOptions && !allowed {
				checkError(t, response, 403, "cors_denied")
			}
		}
	}
}

func TestReadinessReportsDependencyFailure(t *testing.T) {
	for _, broken := range []backend{{databaseErr: errors.New("PG unavailable")}, {duckErr: errors.New("DuckDB unavailable")}} {
		handler := testHandler(broken, nil)
		for _, path := range []string{"/healthz", "/readyz"} {
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, path, nil))
			if path == "/healthz" {
				if response.Code != 200 || !strings.Contains(response.Body.String(), `"ok"`) {
					t.Errorf("liveness = %d %s", response.Code, response.Body.String())
				}
			} else {
				checkError(t, response, 503, "not_ready")
			}
		}
	}
}

func TestQueryLimitAndInternalErrors(t *testing.T) {
	for _, sample := range []struct {
		err        error
		status     int
		structCode string
	}{
		{storage.ErrQueryLimit, 422, "query_limit"},
		{errors.New("private database details"), 500, "internal_error"},
	} {
		handler := testHandler(backend{search: func(context.Context, storage.TraceFilter) ([]storage.TraceSummary, error) {
			return nil, sample.err
		}}, nil)
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/traces", nil))
		checkError(t, response, sample.status, sample.structCode)
		if strings.Contains(response.Body.String(), "private database details") {
			t.Error("exposed backend error")
		}
	}
}

func TestServedOpenAPIIncludesEveryRoute(t *testing.T) {
	response := httptest.NewRecorder()
	testHandler(backend{}, nil).ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/openapi.json", nil))
	var doc struct {
		Version string                                `json:"openapi"`
		Paths   map[string]map[string]json.RawMessage `json:"paths"`
	}
	if response.Code != 200 || json.Unmarshal(response.Body.Bytes(), &doc) != nil || doc.Version != "3.1.1" {
		t.Fatalf("invalid document response, status %d", response.Code)
	}
	paths := []string{"/healthz", "/readyz", "/openapi.json", "/api/v1/traces", "/api/v1/traces/{trace_id}",
		"/api/v1/traces/{trace_id}/logs", "/api/v1/services", "/api/v1/services/{service}/summary"}
	paths = append(paths, "/api/v1/overview", "/api/v1/incidents/{incident_id}", "/api/v1/incidents/recent",
		"/api/v1/releases", "/api/v1/releases/compare", "/api/v1/dependencies", "/api/v1/incidents/clusters")
	if len(doc.Paths["/api/v1/incidents"]["post"]) == 0 {
		t.Error("missing POST /api/v1/incidents")
	}
	if len(doc.Paths) != len(paths)+1 {
		t.Errorf("document has %d routes, want %d", len(doc.Paths), len(paths)+1)
	}
	for _, path := range paths {
		if len(doc.Paths[path]["get"]) == 0 {
			t.Errorf("missing GET %s", path)
		}
	}
}

func checkError(t *testing.T, response *httptest.ResponseRecorder, want int, code string) {
	t.Helper()
	var body struct {
		Error apiError `json:"error"`
	}
	if response.Code != want || json.Unmarshal(response.Body.Bytes(), &body) != nil || body.Error.Code != code || body.Error.Message == "" {
		t.Fatalf("error = %d %s, want %d %s", response.Code, response.Body.String(), want, code)
	}
}

func testHandler(b backend, origins []string) http.Handler {
	return New(b, b, origins, slog.New(slog.NewTextHandler(io.Discard, nil)))
}

type backend struct {
	search               func(context.Context, storage.TraceFilter) ([]storage.TraceSummary, error)
	databaseErr, duckErr error
}

func (b backend) SearchTraces(ctx context.Context, f storage.TraceFilter) ([]storage.TraceSummary, error) {
	if b.search == nil {
		return nil, nil
	}
	return b.search(ctx, f)
}

func (backend) TraceSummary(context.Context, string) (storage.TraceSummary, error) {
	return storage.TraceSummary{}, storage.ErrNotFound
}

func (backend) TraceDetails(context.Context, string) (storage.TraceSummary, []telemetry.Envelope, error) {
	return storage.TraceSummary{}, nil, storage.ErrNotFound
}

func (backend) ListServices(context.Context, string, int) ([]string, error) { return nil, nil }

func (backend) ServiceSummary(context.Context, string, int64, int64) (storage.ServiceSummary, error) {
	return storage.ServiceSummary{}, storage.ErrNotFound
}

func (b backend) QueryReady(context.Context) error { return b.databaseErr }

func (backend) PersistInvestigation(context.Context, string, []byte, []byte) (string, error) {
	return "", nil
}

func (backend) Investigation(context.Context, string) ([]byte, []byte, error) {
	return nil, nil, storage.ErrNotFound
}

func (b backend) Ping(context.Context) error { return b.duckErr }

func (backend) TraceLogsPage(context.Context, string, string, duckdb.Window, *storage.LogCursor, int) ([]parquet.Row, error) {
	return nil, nil
}

type failingIncidentStore struct{ backend }

func (failingIncidentStore) TraceDetails(_ context.Context, id string) (storage.TraceSummary, []telemetry.Envelope, error) {
	return storage.TraceSummary{TraceID: id, StartNS: 1, EndNS: 2}, []telemetry.Envelope{{
		TraceID: id, SpanID: "0101010101010101", SignalType: telemetry.SignalSpan,
		ServiceName: "payment", Span: &telemetry.Span{Status: "ERROR", StartTimeUnixNano: 1, EndTimeUnixNano: 2},
	}}, nil
}

func (failingIncidentStore) PersistInvestigation(context.Context, string, []byte, []byte) (string, error) {
	return "", errors.New("storage unavailable")
}

func TestIncidentPersistenceFailure(t *testing.T) {
	h := New(failingIncidentStore{}, backend{}, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/incidents", strings.NewReader(`{"trace_id":"`+exampleID+`"}`))
	req.Header.Set("Content-Type", "application/json")
	h.ServeHTTP(w, req)
	checkError(t, w, http.StatusInternalServerError, "internal_error")
	if strings.Contains(w.Body.String(), "storage unavailable") {
		t.Fatal("storage details leaked")
	}
}

func TestIncidentRejectsCrossOriginAndNonJSONWrites(t *testing.T) {
	handler := testHandler(backend{}, []string{"http://localhost:3000"})
	for _, tt := range []struct {
		origin      string
		contentType string
		want        int
		code        string
	}{
		{"http://example.org", "application/json", 403, "cors_denied"},
		{"", "text/plain", 415, "unsupported_media_type"},
	} {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/incidents", strings.NewReader(`{"trace_id":"`+exampleID+`"}`))
		req.Header.Set("Origin", tt.origin)
		req.Header.Set("Content-Type", tt.contentType)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		checkError(t, w, tt.want, tt.code)
	}
}

func (backend) RecentIncidents(context.Context, int) ([]storage.IncidentSummary, error) {
	return nil, nil
}

func (backend) Overview(context.Context, int64) (storage.Overview, error) {
	return storage.Overview{}, nil
}

func (backend) ReleaseVersions(context.Context, int64, int64) ([]storage.ServiceVersion, error) {
	return []storage.ServiceVersion{}, nil
}
func (backend) ReleaseEndpoints(context.Context, string, string, string, int64, int64) ([]storage.EndpointSample, error) {
	return []storage.EndpointSample{}, nil
}

func (backend) Dependencies(context.Context, int64, int64) ([]storage.Dependency, error) {
	return []storage.Dependency{}, nil
}

func (backend) FailureClusters(context.Context, int64, int64) ([]storage.FailureCluster, error) {
	return []storage.FailureCluster{}, nil
}
