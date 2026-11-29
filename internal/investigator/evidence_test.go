package investigator

import (
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"traceflow/internal/correlation"
	"traceflow/internal/storage"
	"traceflow/internal/telemetry"
)

func TestCollectIsStableAndLinksEveryItemToSource(t *testing.T) {
	const traceID = "01010101010101010101010101010101"
	graph := &correlation.Graph{TraceID: traceID, Status: "ERROR", Services: []string{"payment"},
		Spans: []correlation.Node{{Envelope: telemetry.Envelope{TraceID: traceID, SpanID: "0101010101010101", ServiceName: "payment",
			SignalType: telemetry.SignalSpan, Span: &telemetry.Span{Status: "ERROR", StatusMessage: "deadline exceeded",
				StartTimeUnixNano: 10, Events: []telemetry.SpanEvent{{Name: "RPC failed", TimeUnixNano: 11}}}}}},
		Warnings: []correlation.Warning{{Code: correlation.MissingParent, SpanID: "0101010101010101", ReferencedSpanID: "0202020202020202"}}}
	logs := []Log{{EventID: "log:" + strings.Repeat("a", 64), TimeNS: 12, Service: "payment", Body: "timeout"}}
	first, err := Collect(storage.TraceSummary{TraceID: traceID}, graph, logs)
	if err != nil {
		t.Fatal(err)
	}
	second, err := Collect(storage.TraceSummary{TraceID: traceID}, graph, logs)
	if err != nil || !reflect.DeepEqual(first, second) {
		t.Fatalf("unstable bundle: %v", err)
	}
	if len(first.Evidence) != 4 || len(first.Timeline) != 3 {
		t.Fatalf("bundle missing source evidence: %+v", first)
	}
	for _, item := range first.Evidence {
		if item.EvidenceID == "" || item.TraceID != traceID {
			t.Errorf("invalid evidence source: %+v", item)
		}
	}
}

func TestCollectRejectsMismatchedTraceAndInvalidLogs(t *testing.T) {
	graph := &correlation.Graph{TraceID: "01010101010101010101010101010101"}
	if _, err := Collect(storage.TraceSummary{TraceID: "02020202020202020202020202020202"}, graph, nil); err == nil {
		t.Fatal("accepted mismatched trace")
	}
	if _, err := Collect(storage.TraceSummary{TraceID: graph.TraceID}, graph, []Log{{EventID: "log:bad", Service: "svc"}}); err == nil {
		t.Fatal("accepted invalid source ID")
	}
}

func TestCollectEnforcesBundleLimits(t *testing.T) {
	const traceID = "01010101010101010101010101010101"
	graph := &correlation.Graph{TraceID: traceID, Status: "ERROR"}
	logs := make([]Log, MaxEvidenceItems+1)
	for i := range logs {
		logs[i] = Log{EventID: fmt.Sprintf("log:%064x", i+1), Service: "payment", Body: "failed"}
	}
	if _, err := Collect(storage.TraceSummary{TraceID: traceID}, graph, logs); !errors.Is(err, storage.ErrQueryLimit) {
		t.Fatalf("item limit error = %v", err)
	}
	tooLarge := Log{EventID: "log:" + strings.Repeat("f", 64), Service: "payment", Body: strings.Repeat("x", MaxEvidenceBytes)}
	if _, err := Collect(storage.TraceSummary{TraceID: traceID}, graph, []Log{tooLarge}); !errors.Is(err, storage.ErrQueryLimit) {
		t.Fatalf("byte limit error = %v", err)
	}
}
