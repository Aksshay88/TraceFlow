package correlation

import (
	"errors"
	"reflect"
	"slices"
	"testing"

	"traceflow/internal/telemetry"
)

const (
	traceID      = "01010101010101010101010101010101"
	otherTraceID = "02020202020202020202020202020202"
	rootID       = "0101010101010101"
	producerID   = "0202020202020202"
	consumerID   = "0303030303030303"
)

func TestBuildCrossServiceTraceIsIndependentOfArrivalOrder(t *testing.T) {
	root := envelope(rootID, "", "gateway", 20)
	root.Status = "OK"
	root.Events = []telemetry.SpanEvent{{Name: "received", TimeUnixNano: 20}}
	producer := envelope(producerID, rootID, "orders", 10)
	consumer := envelope(consumerID, producerID, "inventory", 30)
	consumer.Status = "ERROR"
	consumer.Events = []telemetry.SpanEvent{
		{Name: "failed", TimeUnixNano: 45},
		{Name: "started", TimeUnixNano: 30},
	}
	input := []telemetry.Envelope{consumer, producer, root}
	graph := buildGraph(t, input...)
	reordered := buildGraph(t, root, consumer, producer)
	if !reflect.DeepEqual(graph, reordered) {
		t.Fatalf("arrival order changed the graph: %+v vs %+v", graph, reordered)
	}
	if got := []string{input[0].SpanID, input[1].SpanID, input[2].SpanID}; !slices.Equal(got, []string{consumerID, producerID, rootID}) {
		t.Fatalf("Build changed its input order: %v", got)
	}
	if graph.Status != "ERROR" || !slices.Equal(graph.Services, []string{"gateway", "inventory", "orders"}) ||
		!slices.Equal(graph.RootSpanIDs, []string{rootID}) || len(graph.Warnings) != 0 {
		t.Fatalf("unexpected trace metadata: %+v", graph)
	}

	// The producer started before its parent according to its service clock.
	// Its explicit parent ID still controls the relationship.
	if graph.Spans[0].SpanID != producerID ||
		!slices.Equal(graph.Spans[0].ChildSpanIDs, []string{consumerID}) ||
		!slices.Equal(graph.Spans[1].ChildSpanIDs, []string{producerID}) {
		t.Fatalf("unexpected parent-child edges: %+v", graph.Spans)
	}
	events := []string{graph.Timeline[0].Name, graph.Timeline[1].Name, graph.Timeline[2].Name}
	if !slices.Equal(events, []string{"received", "started", "failed"}) || graph.Timeline[1].SpanID != consumerID ||
		graph.Spans[2].Events[0].Name != "failed" {
		t.Fatalf("unexpected timeline or altered original events: %+v", graph.Timeline)
	}
}

func TestBuildPartialTraceThenResolveLateSpans(t *testing.T) {
	consumer := envelope(consumerID, rootID, "worker", 10)
	consumer.SpanLinks = []telemetry.SpanLink{{TraceID: traceID, SpanID: producerID}}
	partial := buildGraph(t, consumer)
	want := []Warning{{MissingParent, consumerID, rootID}, {MissingLinkTarget, consumerID, producerID}}
	if len(partial.RootSpanIDs) != 0 || !slices.Equal(partial.Warnings, want) || partial.Links[0].TargetInGraph {
		t.Fatalf("unexpected partial graph: %+v", partial)
	}

	root := envelope(rootID, "", "gateway", 10)
	producer := envelope(producerID, rootID, "orders", 10)
	complete := buildGraph(t, consumer, producer, root)
	if len(complete.Warnings) != 0 || !slices.Equal(complete.RootSpanIDs, []string{rootID}) ||
		!slices.Equal(complete.Spans[0].ChildSpanIDs, []string{producerID, consumerID}) ||
		!complete.Links[0].TargetInGraph {
		t.Fatalf("late spans did not resolve the graph: %+v", complete)
	}
}

func TestBuildPreservesSameTraceAndCrossTraceMessagingLinks(t *testing.T) {
	producer := envelope(producerID, "", "orders", 1)
	producer.Kind = "PRODUCER"
	consumer := envelope(consumerID, "", "inventory", 2)
	consumer.Kind = "CONSUMER"
	consumer.Attributes = map[string]any{"messaging.system.name": "kafka"}
	consumer.SpanLinks = []telemetry.SpanLink{
		{TraceID: traceID, SpanID: producerID},
		// Even the same span ID refers to a different span in another trace.
		{TraceID: otherTraceID, SpanID: producerID, Flags: 1, TraceState: "kafka=test",
			Attributes: map[string]any{"messaging.message.id": "message-1"}, DroppedAttributesCount: 1},
	}
	graph := buildGraph(t, consumer, producer)
	if !slices.Equal(graph.RootSpanIDs, []string{producerID, consumerID}) ||
		len(graph.Spans[0].ChildSpanIDs) != 0 || len(graph.Warnings) != 0 || len(graph.Links) != 2 {
		t.Fatalf("span links changed parent relationships: %+v", graph)
	}
	if got := graph.Links[0]; got.SourceSpanID != consumerID || !got.TargetInGraph ||
		got.Target.TraceID != traceID || got.Target.SpanID != producerID {
		t.Fatalf("unexpected same-trace link: %+v", got)
	}
	if got := graph.Links[1]; got.SourceSpanID != consumerID || got.TargetInGraph ||
		!reflect.DeepEqual(got.Target, consumer.SpanLinks[1]) {
		t.Fatalf("cross-trace link provenance lost: %+v", got)
	}
}

func TestBuildBreaksParentCycles(t *testing.T) {
	first := envelope(rootID, producerID, "gateway", 1)
	second := envelope(producerID, rootID, "orders", 2)
	self := envelope(consumerID, consumerID, "inventory", 3)
	graph := buildGraph(t, self, second, first)
	want := []Warning{{ParentCycle, rootID, producerID}, {ParentCycle, consumerID, consumerID}}
	if !slices.Equal(graph.Warnings, want) || len(graph.RootSpanIDs) != 0 ||
		!slices.Equal(graph.Spans[0].ChildSpanIDs, []string{producerID}) ||
		len(graph.Spans[1].ChildSpanIDs) != 0 || len(graph.Spans[2].ChildSpanIDs) != 0 ||
		graph.Spans[0].ParentSpanID != producerID {
		t.Fatalf("expected acyclic child lists with original parent IDs: %+v", graph)
	}
}

func TestBuildRejectsInvalidInput(t *testing.T) {
	if _, err := Build("invalid", nil); !errors.Is(err, ErrInvalidTraceID) {
		t.Fatalf("invalid trace ID error = %v", err)
	}
	if _, err := Build(traceID, nil); !errors.Is(err, ErrTraceNotFound) {
		t.Fatalf("empty trace error = %v", err)
	}
	span := envelope(rootID, "", "gateway", 1)
	if _, err := Build(otherTraceID, []telemetry.Envelope{span}); err == nil {
		t.Fatal("accepted a span from another trace")
	}
	if _, err := Build(traceID, []telemetry.Envelope{span, span}); err == nil {
		t.Fatal("accepted duplicate span IDs")
	}
}

func buildGraph(t *testing.T, spans ...telemetry.Envelope) *Graph {
	t.Helper()
	graph, err := Build(traceID, spans)
	if err != nil {
		t.Fatal(err)
	}
	return graph
}

func envelope(spanID, parent, service string, start uint64) telemetry.Envelope {
	return telemetry.Envelope{
		SchemaVersion: telemetry.SchemaVersion, TraceID: traceID, SpanID: spanID,
		SignalType: telemetry.SignalSpan, ServiceName: service,
		Span: &telemetry.Span{ParentSpanID: parent, Status: "UNSET", StartTimeUnixNano: start},
	}
}
