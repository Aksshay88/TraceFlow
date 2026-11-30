package integration

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net/url"
	"os"
	"testing"
	"time"

	traceservice "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	trace "go.opentelemetry.io/proto/otlp/trace/v1"
)

func TestFailureClusterIntegration(t *testing.T) {
	base := os.Getenv("TRACEFLOW_INTEGRATION_QUERY_API")
	if base == "" || os.Getenv("TRACEFLOW_INTEGRATION_OTLP") == "" {
		t.Skip("run make test-integration against the Compose stack")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	client := queryClient{ctx: ctx, base: base}
	exporter := traceservice.NewTraceServiceClient(connect(t))
	service := "cluster-test-" + rand.Text()
	resource := queryResource(service)
	start := time.Now().UTC().Add(-time.Minute).Truncate(time.Millisecond)
	end := start.Add(10 * time.Millisecond)
	a, b, outside := make([]byte, 16), make([]byte, 16), make([]byte, 16)
	rand.Read(a)
	rand.Read(b)
	rand.Read(outside)

	const timeout = "dependency timed out"
	const unavailable = "dependency unavailable"
	points := []struct {
		traceID  []byte
		spanByte byte
		op       string
		message  string
		offsetMS int
		failed   bool
	}{
		{a, 1, "lookup", timeout, 0, true},
		{a, 2, "lookup", timeout, 1, true}, // retry in the same trace
		{b, 1, "lookup", timeout, 2, true},
		{a, 3, "lookup", unavailable, 3, true}, // distinct signature
		{b, 2, "index", timeout, 4, true},      // same message, distinct operation
		{outside, 1, "lookup", timeout, 5, false},
		{outside, 2, "lookup", timeout, 10, true}, // exclusive upper bound
	}
	for _, p := range points {
		s := span(p.traceID, p.spanByte)
		s.Name = p.op
		s.EndTimeUnixNano = uint64(start.Add(time.Duration(p.offsetMS) * time.Millisecond).UnixNano())
		s.StartTimeUnixNano = s.EndTimeUnixNano - uint64(time.Millisecond)
		s.Status = &trace.Status{Code: trace.Status_STATUS_CODE_OK}
		if p.failed {
			s.Status = &trace.Status{Code: trace.Status_STATUS_CODE_ERROR, Message: p.message}
		}
		if _, err := exporter.Export(ctx, traceRequest(resource, s)); err != nil {
			t.Fatal(err)
		}
	}

	// Wait for the excluded fixtures as well so a processing lag cannot mask a bad filter.
	waitFor(t, ctx, func() error {
		var detail struct {
			Trace struct {
				SpanCount int `json:"span_count"`
			} `json:"trace"`
		}
		if err := client.get("/api/v1/traces/"+hex.EncodeToString(outside), &detail); err != nil {
			return err
		}
		if detail.Trace.SpanCount != 2 {
			return fmt.Errorf("waiting for excluded spans")
		}
		return nil
	})

	// Assert the public HTTP contract independently of the store representation.
	type cluster struct {
		Service    string `json:"service"`
		Operation  string `json:"operation"`
		ErrorValue string `json:"error_value"`
		TraceCount int    `json:"trace_count"`
		FirstSeen  int64  `json:"first_seen_ns"`
		LastSeen   int64  `json:"last_seen_ns"`
		TraceID    string `json:"trace_id"`
		SpanID     string `json:"span_id"`
	}
	params := url.Values{"start_time": {start.Format(time.RFC3339Nano)}, "end_time": {end.Format(time.RFC3339Nano)}}
	expected := []struct {
		op, message            string
		count, firstMS, lastMS int
		exampleTrace           []byte
		exampleSpan            byte
	}{
		{"lookup", timeout, 2, 0, 2, b, 1},
		{"lookup", unavailable, 1, 3, 3, a, 3},
		{"index", timeout, 1, 4, 4, b, 2},
	}
	waitFor(t, ctx, func() error {
		var groups []cluster
		if err := client.get("/api/v1/incidents/clusters?"+params.Encode(), &groups); err != nil {
			return err
		}
		type key struct{ op, value string }
		ours := make(map[key]cluster)
		for _, group := range groups {
			if group.Service == service {
				ours[key{group.Operation, group.ErrorValue}] = group
			}
		}
		if len(ours) != len(expected) {
			return fmt.Errorf("expected %d groups for %s, got %+v", len(expected), service, ours)
		}
		for _, want := range expected {
			got := ours[key{want.op, want.message}]
			wantSpan := span(want.exampleTrace, want.exampleSpan)
			if got.TraceCount != want.count || got.FirstSeen != start.Add(time.Duration(want.firstMS)*time.Millisecond).UnixNano() ||
				got.LastSeen != start.Add(time.Duration(want.lastMS)*time.Millisecond).UnixNano() ||
				got.TraceID != hex.EncodeToString(want.exampleTrace) || got.SpanID != hex.EncodeToString(wantSpan.SpanId) {
				return fmt.Errorf("incorrect group for %s / %s: %+v", want.op, want.message, got)
			}
		}
		return nil
	})
}
