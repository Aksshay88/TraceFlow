package integration

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	logservice "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	traceservice "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	common "go.opentelemetry.io/proto/otlp/common/v1"
	logs "go.opentelemetry.io/proto/otlp/logs/v1"
	resource "go.opentelemetry.io/proto/otlp/resource/v1"
	trace "go.opentelemetry.io/proto/otlp/trace/v1"

	"traceflow/internal/correlation"
	"traceflow/internal/investigator"
	"traceflow/internal/storage"
)

func TestQueryAPIIntegration(t *testing.T) {
	base := os.Getenv("TRACEFLOW_INTEGRATION_QUERY_API")
	if base == "" || os.Getenv("TRACEFLOW_INTEGRATION_OTLP") == "" {
		t.Skip("run make test-integration against the Compose stack")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 55*time.Second)
	defer cancel()
	api := queryClient{ctx: ctx, base: base}

	for path, want := range map[string]string{"/healthz": "ok", "/readyz": "ready"} {
		var body struct{ Status string }
		if err := api.get(path, &body); err != nil || body.Status != want {
			t.Fatalf("%s status=%q err=%v", path, body.Status, err)
		}
	}
	var spec struct {
		OpenAPI string `json:"openapi"`
	}
	if err := api.get("/openapi.json", &spec); err != nil || spec.OpenAPI != "3.1.1" {
		t.Fatalf("OpenAPI version=%q err=%v", spec.OpenAPI, err)
	}

	conn := connect(t)
	traceClient := traceservice.NewTraceServiceClient(conn)
	logClient := logservice.NewLogsServiceClient(conn)
	service := "query/payments-" + strings.ToLower(rand.Text())
	res := queryResource(service)
	other := queryResource("query-gateway")
	failedTrace, successfulTrace := make([]byte, 16), make([]byte, 16)
	rand.Read(failedTrace)
	rand.Read(successfulTrace)
	failedID, successfulID := hex.EncodeToString(failedTrace), hex.EncodeToString(successfulTrace)
	stamp := time.Now().UTC().Add(-time.Minute).Truncate(time.Microsecond)
	start := uint64(stamp.UnixNano())
	failed := span(failedTrace, 1)
	failed.ParentSpanId = span(failedTrace, 99).SpanId
	failed.StartTimeUnixNano, failed.EndTimeUnixNano = start, start+10_000_000
	failed.Status = &trace.Status{Code: trace.Status_STATUS_CODE_ERROR}
	root, accepted := span(successfulTrace, 1), span(successfulTrace, 2)
	root.StartTimeUnixNano, root.EndTimeUnixNano = start, start+22_000_000
	root.Status = &trace.Status{Code: trace.Status_STATUS_CODE_OK}
	accepted.ParentSpanId = root.SpanId
	accepted.StartTimeUnixNano, accepted.EndTimeUnixNano = start+2_000_000, start+22_000_000
	for _, item := range []struct {
		res  *resource.Resource
		span *trace.Span
	}{{res, failed}, {res, accepted}, {other, root}} {
		if _, err := traceClient.Export(ctx, traceRequest(item.res, item.span)); err != nil {
			t.Fatalf("export span: %v", err)
		}
	}
	logStamp := start + 5
	if _, err := logClient.Export(ctx, logRequest(res,
		&logs.LogRecord{TraceId: failedTrace, SpanId: failed.SpanId, TimeUnixNano: logStamp, Body: textValue("first")},
		&logs.LogRecord{TraceId: failedTrace, SpanId: failed.SpanId, TimeUnixNano: logStamp, Body: textValue("second")},
	)); err != nil {
		t.Fatalf("export logs: %v", err)
	}
	waitFor(t, ctx, func() error {
		var response struct{ Trace storage.TraceSummary }
		if err := api.get("/api/v1/traces/"+successfulID, &response); err != nil {
			return err
		}
		if response.Trace.StartNS != int64(start) || response.Trace.SpanCount != 2 || response.Trace.Status != "OK" {
			return fmt.Errorf("waiting for the complete trace, got %+v", response.Trace)
		}
		return nil
	})

	filter := url.Values{"service": {service}, "limit": {"1"}}
	path := "/api/v1/traces?"
	var first apiPage[storage.TraceSummary]
	waitFor(t, ctx, func() error {
		first = apiPage[storage.TraceSummary]{}
		if err := api.get(path+filter.Encode(), &first); err != nil {
			return err
		}
		if len(first.Items) != 1 || first.Next == "" {
			return fmt.Errorf("waiting for two matching traces, got %+v", first)
		}
		return nil
	})
	filter.Set("cursor", first.Next)
	var second apiPage[storage.TraceSummary]
	wantIDs := []string{max(failedID, successfulID), min(failedID, successfulID)}
	if err := api.get(path+filter.Encode(), &second); err != nil || len(second.Items) != 1 || second.Next != "" ||
		first.Items[0].TraceID != wantIDs[0] || second.Items[0].TraceID != wantIDs[1] {
		t.Fatalf("trace cursor order or tie-breaker wrong: first=%+v second=%+v err=%v", first, second, err)
	}
	filter.Del("cursor")
	filter.Set("status", "ERROR")
	assertTraceSearch(t, api, filter, failedID)
	filter.Del("status")
	filter.Set("min_duration_ms", "15")
	assertTraceSearch(t, api, filter, successfulID)
	filter.Del("min_duration_ms")
	filter.Set("end_time", stamp.Format(time.RFC3339Nano))
	assertTraceSearch(t, api, filter)
	filter.Del("end_time")
	filter.Set("start_time", stamp.Add(time.Nanosecond).Format(time.RFC3339Nano))
	assertTraceSearch(t, api, filter)

	var detail struct {
		Trace storage.TraceSummary `json:"trace"`
		Graph correlation.Graph    `json:"graph"`
	}
	failedPath := "/api/v1/traces/" + failedID
	if err := api.get(failedPath, &detail); err != nil || detail.Trace.TraceID != failedID || detail.Trace.Status != "ERROR" ||
		detail.Trace.RootService != nil || detail.Trace.StartNS != int64(start) || len(detail.Graph.Spans) != 1 ||
		len(detail.Graph.Warnings) != 1 || detail.Graph.Warnings[0].Code != correlation.MissingParent {
		t.Fatalf("trace detail = %+v, err=%v", detail, err)
	}

	logPath := failedPath + "/logs?limit=1"
	var firstLogs, secondLogs apiPage[apiLog]
	waitFor(t, ctx, func() error {
		firstLogs = apiPage[apiLog]{}
		if err := api.get(logPath, &firstLogs); err != nil {
			return err
		}
		if len(firstLogs.Items) != 1 || firstLogs.Next == "" {
			return fmt.Errorf("waiting for archived logs, got %d log items", len(firstLogs.Items))
		}
		return nil
	})
	if err := api.get(logPath+"&cursor="+url.QueryEscape(firstLogs.Next), &secondLogs); err != nil ||
		len(secondLogs.Items) != 1 || secondLogs.Next != "" {
		t.Fatalf("log pagination = %+v, err=%v", secondLogs, err)
	}
	a, b := firstLogs.Items[0], secondLogs.Items[0]
	bodies := []string{fmt.Sprint(a.Envelope.Body), fmt.Sprint(b.Envelope.Body)}
	slices.Sort(bodies)
	if a.EventID >= b.EventID || a.TimeNS != int64(logStamp) || b.TimeNS != int64(logStamp) ||
		!slices.Equal(bodies, []string{"first", "second"}) {
		t.Fatalf("unexpected log ordering or envelope: %+v %+v", a, b)
	}
	bundle, err := investigator.Collect(detail.Trace, &detail.Graph, []investigator.Log{
		{EventID: a.EventID, TimeNS: a.TimeNS, Service: service, Body: fmt.Sprint(a.Envelope.Body)},
		{EventID: b.EventID, TimeNS: b.TimeNS, Service: service, Body: fmt.Sprint(b.Envelope.Body)},
	})
	if err != nil || bundle.TraceID != failedID || len(bundle.Evidence) < 4 || len(bundle.Timeline) < 2 {
		t.Fatalf("persisted trace and logs produced no usable evidence bundle: %+v err=%v", bundle, err)
	}
	var emptyLogs apiPage[apiLog]
	if err := api.get(logPath+"&span_id="+hex.EncodeToString(failed.SpanId), &firstLogs); err != nil || len(firstLogs.Items) != 1 || firstLogs.Next == "" {
		t.Fatalf("filtered span logs = %+v, err=%v", firstLogs, err)
	}
	if err := api.get(logPath+"&span_id="+hex.EncodeToString(accepted.SpanId), &emptyLogs); err != nil || len(emptyLogs.Items) != 0 {
		t.Fatalf("unrelated span returned logs: %+v, err=%v", emptyLogs, err)
	}
	endLog := time.Unix(0, int64(logStamp)).UTC().Format(time.RFC3339Nano)
	if err := api.get(logPath+"&end_time="+url.QueryEscape(endLog), &emptyLogs); err != nil || len(emptyLogs.Items) != 0 {
		t.Fatalf("end_time did not exclude equal log timestamps: %+v, err=%v", emptyLogs, err)
	}

	var list, pageOne, pageTwo apiPage[string]
	if err := api.get("/api/v1/services?limit=100", &list); err != nil || !slices.Contains(list.Items, service) {
		t.Fatalf("service list = %+v, err=%v", list, err)
	}
	if err := api.get("/api/v1/services?limit=1", &pageOne); err != nil || len(pageOne.Items) != 1 || pageOne.Next == "" {
		t.Fatalf("first service page = %+v, err=%v", pageOne, err)
	}
	if err := api.get("/api/v1/services?limit=1&cursor="+url.QueryEscape(pageOne.Next), &pageTwo); err != nil ||
		len(pageTwo.Items) != 1 || pageOne.Items[0] == pageTwo.Items[0] {
		t.Fatalf("second service page = %+v, err=%v", pageTwo, err)
	}
	bounds := url.Values{"start_time": {stamp.Format(time.RFC3339Nano)}, "end_time": {stamp.Add(time.Second).Format(time.RFC3339Nano)}}
	var serviceSummary storage.ServiceSummary
	if err := api.get("/api/v1/services/"+url.PathEscape(service)+"/summary?"+bounds.Encode(), &serviceSummary); err != nil ||
		serviceSummary.Service != service || serviceSummary.RequestCount != 2 || serviceSummary.ErrorCount != 1 ||
		serviceSummary.ErrorRate != 0.5 || serviceSummary.Latency.P50MS != 15 || len(serviceSummary.RecentFailures) != 1 ||
		serviceSummary.RecentFailures[0].TraceID != failedID {
		t.Fatalf("service summary = %+v, err=%v", serviceSummary, err)
	}
}

func queryResource(service string) *resource.Resource {
	return &resource.Resource{Attributes: []*common.KeyValue{{Key: "service.name", Value: textValue(service)}}}
}

func assertTraceSearch(t *testing.T, api queryClient, parameters url.Values, want ...string) {
	t.Helper()
	var page apiPage[storage.TraceSummary]
	if err := api.get("/api/v1/traces?"+parameters.Encode(), &page); err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, item := range page.Items {
		ids = append(ids, item.TraceID)
	}
	if !slices.Equal(ids, want) || page.Next != "" {
		t.Fatalf("filter %v returned %v, want %v", parameters, ids, want)
	}
}

type apiPage[T any] struct {
	Items []T    `json:"items"`
	Next  string `json:"next_cursor"`
}

type apiLog struct {
	EventID  string `json:"event_id"`
	TimeNS   int64  `json:"time_ns"`
	Envelope struct {
		Body any `json:"body"`
	} `json:"envelope"`
}

type queryClient struct {
	ctx  context.Context
	base string
}

func (c queryClient) get(path string, result any) error {
	req, err := http.NewRequestWithContext(c.ctx, http.MethodGet, c.base+path, nil)
	if err != nil {
		return err
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(res.Body, 2048))
		return fmt.Errorf("%s returned %d: %s", path, res.StatusCode, body)
	}
	return json.NewDecoder(res.Body).Decode(result)
}

func TestReleaseComparisonIntegration(t *testing.T) {
	base := os.Getenv("TRACEFLOW_INTEGRATION_QUERY_API")
	if base == "" || os.Getenv("TRACEFLOW_INTEGRATION_OTLP") == "" {
		t.Skip("run make test-integration")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	api := queryClient{ctx: ctx, base: base}
	exporter := traceservice.NewTraceServiceClient(connect(t))
	service := "release-test-" + rand.Text()
	start := time.Now().UTC().Add(-time.Minute)
	type point struct {
		version, route string
		ms             int
		failed, client bool
	}
	fixtures := []point{
		{"a", "/items/{id}", 10, false, false}, {"a", "/items/{id}", 20, false, false},
		{"b", "/items/{id}", 50, false, false}, {"b", "/items/{id}", 30, true, false},
		{"b", "/items/{id}", 500, true, true}, {"", "/items/{id}", 500, true, false},
		{"a", "/old", 2, false, false}, {"b", "/new", 3, false, false},
	}
	var ids []string
	for i, fixture := range fixtures {
		id := make([]byte, 16)
		rand.Read(id)
		ids = append(ids, hex.EncodeToString(id))
		s := span(id, 1)
		s.Name = fmt.Sprintf("GET /instance/%d", i)
		s.Kind = trace.Span_SPAN_KIND_SERVER
		if fixture.client {
			s.Kind = trace.Span_SPAN_KIND_CLIENT
		}
		s.StartTimeUnixNano = uint64(start.UnixNano())
		s.EndTimeUnixNano = s.StartTimeUnixNano + uint64(time.Millisecond)*uint64(fixture.ms)
		s.Attributes = []*common.KeyValue{{Key: "http.route", Value: textValue(fixture.route)}, {Key: "http.request.method", Value: textValue("GET")}}
		if fixture.failed {
			s.Status = &trace.Status{Code: trace.Status_STATUS_CODE_ERROR}
		}
		res := queryResource(service)
		if fixture.version != "" {
			res.Attributes = append(res.Attributes, &common.KeyValue{Key: "service.version", Value: textValue(fixture.version)})
		}
		if _, err := exporter.Export(ctx, traceRequest(res, s)); err != nil {
			t.Fatal(err)
		}
	}
	params := url.Values{"service": {service}, "baseline": {"a"}, "candidate": {"b"}, "start_time": {start.Format(time.RFC3339Nano)}, "end_time": {start.Add(time.Second).Format(time.RFC3339Nano)}}
	read := func() ([]storage.EndpointSample, error) {
		var rows []storage.EndpointSample
		err := api.get("/api/v1/releases/compare?"+params.Encode(), &rows)
		return rows, err
	}
	waitFor(t, ctx, func() error {
		rows, err := read()
		if err != nil {
			return err
		}
		if len(rows) != 4 {
			return fmt.Errorf("expected four version/endpoint groups, got %v", rows)
		}
		left, right := rows[0], rows[1]
		if left.Endpoint != "GET /items/{id}" || left.Version != "a" || left.Requests != 2 || left.Errors != 0 || left.P95MS != 19.5 || left.TraceID != ids[1] ||
			right.Version != "b" || right.Requests != 2 || right.Errors != 1 || right.P95MS != 49 || right.TraceID != ids[3] || rows[2].Endpoint != "GET /new" || rows[3].Endpoint != "GET /old" {
			return fmt.Errorf("unexpected aggregates: %+v", rows)
		}
		return nil
	})
	params.Set("start_time", start.Add(time.Nanosecond).Format(time.RFC3339Nano))
	if rows, err := read(); err != nil || len(rows) != 0 {
		t.Fatalf("out-of-window samples: %+v %v", rows, err)
	}
}
