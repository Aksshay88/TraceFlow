package integration

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	traceservice "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	common "go.opentelemetry.io/proto/otlp/common/v1"
	resource "go.opentelemetry.io/proto/otlp/resource/v1"
	trace "go.opentelemetry.io/proto/otlp/trace/v1"

	"traceflow/internal/correlation"
	"traceflow/internal/storage/postgres"
)

func TestTraceGraphIntegration(t *testing.T) {
	dsn := os.Getenv("TRACEFLOW_INTEGRATION_POSTGRES")
	if dsn == "" || os.Getenv("TRACEFLOW_INTEGRATION_OTLP") == "" {
		t.Skip("run make test-integration against the Compose stack")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	store, err := postgres.Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	client := traceservice.NewTraceServiceClient(connect(t))

	traceID, otherTraceID := make([]byte, 16), make([]byte, 16)
	rand.Read(traceID)
	rand.Read(otherTraceID)
	root := span(traceID, 1)
	root.Name = "checkout"
	producer := span(traceID, 2)
	producer.Name, producer.Kind, producer.ParentSpanId = "send order", trace.Span_SPAN_KIND_PRODUCER, root.SpanId
	worker := span(traceID, 3)
	worker.Name, worker.Kind, worker.ParentSpanId = "process order", trace.Span_SPAN_KIND_CONSUMER, root.SpanId
	worker.Status = &trace.Status{Code: trace.Status_STATUS_CODE_ERROR}
	externalProducer := span(otherTraceID, 2)
	externalProducer.Name, externalProducer.Kind = "send inventory update", trace.Span_SPAN_KIND_PRODUCER

	messaging := &common.KeyValue{Key: "messaging.system.name", Value: textValue("kafka")}
	for _, msgSpan := range []*trace.Span{producer, worker, externalProducer} {
		msgSpan.Attributes = []*common.KeyValue{messaging}
	}
	worker.Events = []*trace.Span_Event{
		{Name: "failed", TimeUnixNano: 1790000000000000008},
		{Name: "started", TimeUnixNano: 1790000000000000002},
	}
	worker.Links = []*trace.Span_Link{
		{TraceId: traceID, SpanId: producer.SpanId},
		{TraceId: otherTraceID, SpanId: externalProducer.SpanId, TraceState: "kafka=enabled",
			Attributes: []*common.KeyValue{
				{Key: "messaging.kafka.offset", Value: &common.AnyValue{Value: &common.AnyValue_IntValue{IntValue: 9007199254740993}}},
			}},
	}
	export := func(service string, event *trace.Span) {
		t.Helper()
		res := &resource.Resource{Attributes: []*common.KeyValue{{Key: "service.name", Value: textValue(service)}}}
		if _, err := client.Export(ctx, traceRequest(res, event)); err != nil {
			t.Fatalf("export %s: %v", event.Name, err)
		}
	}

	key, otherKey := hex.EncodeToString(traceID), hex.EncodeToString(otherTraceID)
	rootID, producerID, workerID := hex.EncodeToString(root.SpanId), hex.EncodeToString(producer.SpanId), hex.EncodeToString(worker.SpanId)
	export("inventory", worker)
	partial := waitForGraph(t, ctx, store, key, 1)
	wantWarnings := []correlation.Warning{
		{Code: correlation.MissingParent, SpanID: workerID, ReferencedSpanID: rootID},
		{Code: correlation.MissingLinkTarget, SpanID: workerID, ReferencedSpanID: producerID},
	}
	if !slices.Equal(partial.Warnings, wantWarnings) || len(partial.RootSpanIDs) != 0 ||
		len(partial.Links) != 2 || partial.Links[0].TargetInGraph || partial.Links[1].TargetInGraph {
		t.Fatalf("unexpected partial graph: %+v", partial)
	}

	export("orders", producer)
	export("gateway", root)
	export("inventory-events", externalProducer)
	graph := waitForGraph(t, ctx, store, key, 3)
	external := waitForGraph(t, ctx, store, otherKey, 1)
	if len(graph.Warnings) != 0 || graph.Status != "ERROR" ||
		!slices.Equal(graph.Services, []string{"gateway", "inventory", "orders"}) ||
		!slices.Equal(graph.RootSpanIDs, []string{rootID}) ||
		!slices.Equal(graph.Spans[0].ChildSpanIDs, []string{producerID, workerID}) {
		t.Fatalf("unexpected completed trace: %+v", graph)
	}
	if len(graph.Links) != 2 {
		t.Fatalf("expected two stored links: %+v", graph.Links)
	}
	localLink, externalLink := graph.Links[0], graph.Links[1]
	if !localLink.TargetInGraph || localLink.SourceSpanID != workerID || localLink.Target.SpanID != producerID ||
		externalLink.TargetInGraph || externalLink.Target.TraceID != otherKey || externalLink.Target.SpanID != external.Spans[0].SpanID ||
		externalLink.Target.TraceState != "kafka=enabled" ||
		externalLink.Target.Attributes["messaging.kafka.offset"] != json.Number("9007199254740993") ||
		graph.Spans[2].Attributes["messaging.system.name"] != "kafka" || graph.Spans[2].Kind != "CONSUMER" {
		t.Fatalf("Kafka messaging metadata or link targets lost: %+v", graph.Links)
	}
	if len(graph.Timeline) != 2 || graph.Timeline[0].Name != "started" || graph.Timeline[1].Name != "failed" ||
		graph.Timeline[0].SpanID != workerID {
		t.Fatalf("unexpected event timeline: %+v", graph.Timeline)
	}
}

func waitForGraph(t *testing.T, ctx context.Context, store *postgres.Store, traceID string, want int) *correlation.Graph {
	t.Helper()
	var graph *correlation.Graph
	waitFor(t, ctx, func() error {
		found, err := correlation.Load(ctx, store, traceID)
		if err != nil {
			return err
		}
		if len(found.Spans) != want {
			return fmt.Errorf("stored graph has %d spans, want %d", len(found.Spans), want)
		}
		graph = found
		return nil
	})
	return graph
}
