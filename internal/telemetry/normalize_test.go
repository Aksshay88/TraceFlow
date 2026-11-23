package telemetry

import (
	"bytes"
	"encoding/json"
	"errors"
	"math"
	"strings"
	"testing"

	common "go.opentelemetry.io/proto/otlp/common/v1"
	logs "go.opentelemetry.io/proto/otlp/logs/v1"
	resource "go.opentelemetry.io/proto/otlp/resource/v1"
	trace "go.opentelemetry.io/proto/otlp/trace/v1"
)

func TestLogIdentity(t *testing.T) {
	field := func(key, value string) *common.KeyValue {
		return &common.KeyValue{Key: key, Value: &common.AnyValue{Value: &common.AnyValue_StringValue{StringValue: value}}}
	}
	log := &logs.LogRecord{
		TimeUnixNano: 1790000000000000001, ObservedTimeUnixNano: 1790000000000000009,
		Attributes: []*common.KeyValue{field("z", "last"), field("a", "first")},
	}
	groups := []*logs.ResourceLogs{{
		Resource:  &resource.Resource{Attributes: []*common.KeyValue{field("service.name", "orders")}},
		ScopeLogs: []*logs.ScopeLogs{{LogRecords: []*logs.LogRecord{log}}},
	}}
	normalize := func() (EventID string) {
		t.Helper()
		records, err := NormalizeLogs(groups)
		if err != nil {
			t.Fatal(err)
		}
		if len(records) != 1 || records[0].Key != "orders" {
			t.Fatalf("expected one log keyed by service name, got %v", records)
		}
		var envelope Envelope
		if err := json.Unmarshal(records[0].Value, &envelope); err != nil {
			t.Fatal(err)
		}
		if envelope.TimeUnixNano != log.TimeUnixNano || envelope.ObservedTimeUnixNano != log.ObservedTimeUnixNano {
			t.Fatal("loss of nanosecond precision")
		}
		return envelope.EventID
	}
	first := normalize()
	log.Attributes[0], log.Attributes[1] = log.Attributes[1], log.Attributes[0]
	log.ObservedTimeUnixNano++
	if next := normalize(); next != first {
		t.Fatal("reordered attributes and a new observation time changed source-timestamped log identity")
	}
	log.Body = field("", "new body").Value
	if next := normalize(); next == first {
		t.Fatal("distinct log bodies have the same identity")
	}
	log.TimeUnixNano = 0
	first = normalize()
	log.ObservedTimeUnixNano++
	if next := normalize(); next == first {
		t.Fatal("an observed-only log identity ignored its timestamp")
	}
}

func TestNormalizeAnyValue(t *testing.T) {
	tests := []struct {
		name string
		in   *common.AnyValue
		want string
	}{
		{"large integer", &common.AnyValue{Value: &common.AnyValue_IntValue{IntValue: math.MaxInt64}}, "9223372036854775807"},
		{"integral double", &common.AnyValue{Value: &common.AnyValue_DoubleValue{DoubleValue: 1}}, "1.0"},
		{"infinity", &common.AnyValue{Value: &common.AnyValue_DoubleValue{DoubleValue: math.Inf(1)}}, `{"double_value":"+Inf"}`},
		{"bytes", &common.AnyValue{Value: &common.AnyValue_BytesValue{BytesValue: []byte{1, 2}}}, `{"bytes_value":"AQI="}`},
		{"boolean", &common.AnyValue{Value: &common.AnyValue_BoolValue{BoolValue: false}}, "false"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			normalized, err := anyValue(tt.in, 0)
			if err != nil {
				t.Fatal(err)
			}
			got, err := json.Marshal(normalized)
			if err != nil || string(got) != tt.want {
				t.Fatalf("value = %s, %v, want %s", got, err, tt.want)
			}
		})
	}
}

func TestRejectInvalidSpans(t *testing.T) {
	tests := []struct {
		name  string
		alter func(*trace.Span)
		want  string
	}{
		{"empty trace ID", func(s *trace.Span) { s.TraceId = nil }, "trace_id"},
		{"zero trace ID", func(s *trace.Span) { s.TraceId = make([]byte, 16) }, "trace_id"},
		{"short span ID", func(s *trace.Span) { s.SpanId = []byte{1} }, "span_id"},
		{"zero parent ID", func(s *trace.Span) { s.ParentSpanId = make([]byte, 8) }, "parent_span_id"},
		{"invalid link", func(s *trace.Span) { s.Links = []*trace.Span_Link{{TraceId: []byte{1}}} }, "link trace_id"},
		{"reversed timestamps", func(s *trace.Span) { s.EndTimeUnixNano = 1 }, "timestamps"},
		{"empty name", func(s *trace.Span) { s.Name = "" }, "span name"},
		{"duplicate attributes", func(s *trace.Span) { s.Attributes = []*common.KeyValue{{Key: "a"}, {Key: "a"}} }, "unique"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			bad := validSpan()
			tt.alter(bad)
			records, err := NormalizeTraces(spanGroups(validSpan(), bad))
			if records != nil || err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("got %d records and %v, want entire batch rejected for %s", len(records), err, tt.want)
			}
		})
	}
}

func TestRejectSpanOnlyLogContext(t *testing.T) {
	records, err := NormalizeLogs([]*logs.ResourceLogs{{
		ScopeLogs: []*logs.ScopeLogs{{LogRecords: []*logs.LogRecord{{SpanId: bytes.Repeat([]byte{1}, 8)}}}},
	}})
	if records != nil || err == nil || !strings.Contains(err.Error(), "requires a trace_id") {
		t.Fatalf("got %d records and %v, want log context rejected", len(records), err)
	}
}

func TestPayloadLimits(t *testing.T) {
	t.Run("record count", func(t *testing.T) {
		spans := make([]*trace.Span, MaxRecordsPerBatch+1)
		for i := range spans {
			spans[i] = validSpan()
		}
		records, err := NormalizeTraces(spanGroups(spans...))
		if records != nil || !errors.Is(err, ErrLimitExceeded) {
			t.Fatalf("got %d records and %v, want record count limit", len(records), err)
		}
	})
	t.Run("encoded bytes", func(t *testing.T) {
		s := validSpan()
		s.Name = strings.Repeat("x", MaxRecordBytes)
		records, err := NormalizeTraces(spanGroups(s))
		if records != nil || !errors.Is(err, ErrLimitExceeded) {
			t.Fatalf("got %d records and %v, want byte limit", len(records), err)
		}
	})
	t.Run("nested values", func(t *testing.T) {
		value := &common.AnyValue{}
		for range maxValueDepth + 1 {
			value = &common.AnyValue{Value: &common.AnyValue_ArrayValue{ArrayValue: &common.ArrayValue{Values: []*common.AnyValue{value}}}}
		}
		if _, err := anyValue(value, 0); !errors.Is(err, ErrLimitExceeded) {
			t.Fatalf("got %v, want nesting limit", err)
		}
	})
}

func spanGroups(spans ...*trace.Span) []*trace.ResourceSpans {
	return []*trace.ResourceSpans{{ScopeSpans: []*trace.ScopeSpans{{Spans: spans}}}}
}

func validSpan() *trace.Span {
	return &trace.Span{
		TraceId: bytes.Repeat([]byte{1}, 16), SpanId: bytes.Repeat([]byte{1}, 8),
		Name: "checkout", StartTimeUnixNano: 2, EndTimeUnixNano: 3,
	}
}
