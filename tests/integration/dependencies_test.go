package integration

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	traceservice "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	trace "go.opentelemetry.io/proto/otlp/trace/v1"

	"traceflow/internal/storage"
)

func TestDependencyIntegration(t *testing.T) {
	base := os.Getenv("TRACEFLOW_INTEGRATION_QUERY_API")
	if base == "" || os.Getenv("TRACEFLOW_INTEGRATION_OTLP") == "" {
		t.Skip("run make test-integration with the services running")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	client := queryClient{ctx: ctx, base: base}
	exporter := traceservice.NewTraceServiceClient(connect(t))
	prefix := "dep-test-" + strings.ToLower(rand.Text())
	parentTrace := make([]byte, 16)
	linkedTrace := make([]byte, 16)
	rand.Read(parentTrace)
	rand.Read(linkedTrace)
	stamp := time.Now().UTC().Add(-time.Minute).Truncate(time.Microsecond)
	start := uint64(stamp.UnixNano())
	parent := span(parentTrace, 1)
	child := span(parentTrace, 2)
	missing := span(parentTrace, 3)
	target := span(linkedTrace, 1)
	linked := span(parentTrace, 4)
	for _, item := range []*trace.Span{parent, child, missing, target, linked} {
		item.StartTimeUnixNano, item.EndTimeUnixNano = start, start+1000
	}
	child.ParentSpanId = parent.SpanId
	child.Status = &trace.Status{Code: trace.Status_STATUS_CODE_ERROR}
	missing.ParentSpanId = span(parentTrace, 99).SpanId
	linked.Links = []*trace.Span_Link{{TraceId: linkedTrace, SpanId: target.SpanId}}
	for _, fixture := range []struct {
		service string
		span    *trace.Span
	}{
		{prefix + "-api", parent}, {prefix + "-db", child}, {prefix + "-missing", missing},
		{prefix + "-producer", target}, {prefix + "-consumer", linked},
	} {
		if _, err := exporter.Export(ctx, traceRequest(queryResource(fixture.service), fixture.span)); err != nil {
			t.Fatal(err)
		}
	}
	params := url.Values{"start_time": {stamp.Format(time.RFC3339Nano)}, "end_time": {stamp.Add(time.Second).Format(time.RFC3339Nano)}}
	read := func() ([]storage.Dependency, error) {
		var edges []storage.Dependency
		err := client.get("/api/v1/dependencies?"+params.Encode(), &edges)
		return edges, err
	}
	waitFor(t, ctx, func() error {
		edges, err := read()
		if err != nil {
			return err
		}
		var ours []storage.Dependency
		for _, edge := range edges {
			if strings.HasPrefix(edge.Source, prefix) || strings.HasPrefix(edge.Target, prefix) {
				ours = append(ours, edge)
			}
		}
		if len(ours) != 2 {
			return fmt.Errorf("expected two relationships, got %+v", ours)
		}
		parentEdge, linkEdge := ours[0], ours[1]
		if parentEdge.Source != prefix+"-api" || parentEdge.Target != prefix+"-db" || parentEdge.Relation != "parent" || parentEdge.Count != 1 || parentEdge.Errors != 1 || parentEdge.TraceID != hex.EncodeToString(parentTrace) || parentEdge.SpanID != hex.EncodeToString(child.SpanId) {
			return fmt.Errorf("unexpected parent edge: %+v", parentEdge)
		}
		if linkEdge.Source != prefix+"-consumer" || linkEdge.Target != prefix+"-producer" || linkEdge.Relation != "link" || linkEdge.Count != 1 || linkEdge.Errors != 0 || linkEdge.TraceID != hex.EncodeToString(parentTrace) || linkEdge.SpanID != hex.EncodeToString(linked.SpanId) {
			return fmt.Errorf("unexpected link edge: %+v", linkEdge)
		}
		return nil
	})
	params.Set("start_time", stamp.Add(time.Microsecond).Format(time.RFC3339Nano))
	edges, err := read()
	if err != nil {
		t.Fatal(err)
	}
	for _, edge := range edges {
		if strings.HasPrefix(edge.Source, prefix) || strings.HasPrefix(edge.Target, prefix) {
			t.Fatalf("out-of-window relationship: %+v", edge)
		}
	}
}
