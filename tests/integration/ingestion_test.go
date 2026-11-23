package integration

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	logservice "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	traceservice "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	common "go.opentelemetry.io/proto/otlp/common/v1"
	logs "go.opentelemetry.io/proto/otlp/logs/v1"
	resource "go.opentelemetry.io/proto/otlp/resource/v1"
	trace "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"traceflow/internal/kafka"
	"traceflow/internal/telemetry"
)

func TestOTLPIngestion(t *testing.T) {
	broker := os.Getenv("TRACEFLOW_INTEGRATION_BROKER")
	if broker == "" {
		t.Skip("run make test-integration against the Compose stack")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	conn := connect(t)
	traces := traceservice.NewTraceServiceClient(conn)
	logClient := logservice.NewLogsServiceClient(conn)

	checkHTTP(t, ctx, "/healthz", http.StatusOK)
	checkHTTP(t, ctx, "/readyz", http.StatusOK)

	traceID := make([]byte, 16)
	rand.Read(traceID)
	traceKey := hex.EncodeToString(traceID)
	service := "ingestion-test-" + rand.Text()
	res := &resource.Resource{Attributes: []*common.KeyValue{
		{Key: "service.name", Value: textValue(service)},
	}}
	const timestamp = uint64(1790000000000000001)
	root, child, sentinel := span(traceID, 1), span(traceID, 2), span(traceID, 3)
	child.ParentSpanId = root.SpanId
	child.Events = []*trace.Span_Event{{Name: "request.failed", TimeUnixNano: timestamp}}
	child.Links = []*trace.Span_Link{{TraceId: traceID, SpanId: root.SpanId}}
	child.Status = &trace.Status{Code: trace.Status_STATUS_CODE_ERROR}

	if _, err := traces.Export(ctx, traceRequest(res, root)); err != nil {
		t.Fatalf("export root span: %v", err)
	}
	if _, err := traces.Export(ctx, traceRequest(res, sentinel, span([]byte{1}, 4))); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("export mixed invalid batch: got %v, want InvalidArgument", err)
	}
	if _, err := traces.Export(ctx, traceRequest(res, child)); err != nil {
		t.Fatalf("export child span: %v", err)
	}
	if _, err := logClient.Export(ctx, logRequest(res,
		&logs.LogRecord{TraceId: traceID, SpanId: child.SpanId, Body: textValue("correlated"), TimeUnixNano: timestamp},
		&logs.LogRecord{Body: textValue("standalone"), ObservedTimeUnixNano: timestamp},
	)); err != nil {
		t.Fatalf("export logs: %v", err)
	}

	reader, err := kgo.NewClient(kgo.SeedBrokers(broker), kgo.ConsumeTopics(kafka.TelemetryTopic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()

	partitions := make(map[string]int32)
	seen := make(map[string]bool)
	for len(seen) < 4 {
		fetches := reader.PollFetches(ctx)
		if err := fetches.Err(); err != nil {
			t.Fatalf("read Kafka after seeing %v: %v", seen, err)
		}
		fetches.EachRecord(func(record *kgo.Record) {
			if !bytes.Equal(record.Key, []byte(traceKey)) && !bytes.Equal(record.Key, []byte(service)) {
				return
			}
			var event telemetry.Envelope
			if err := json.Unmarshal(record.Value, &event); err != nil {
				t.Errorf("decode envelope: %v", err)
				return
			}
			if event.ServiceName != service {
				return
			}
			if event.SchemaVersion != telemetry.SchemaVersion || event.Scope == nil || event.Scope.Name != "integration-test" {
				t.Errorf("unexpected schema version or scope in %s", event.EventID)
			}
			key := traceKey
			var label string
			switch {
			case event.SignalType == telemetry.SignalSpan && event.SpanID == hex.EncodeToString(root.SpanId):
				label = "root"
				if event.Span == nil || event.Operation != root.Name || event.StartTimeUnixNano != timestamp {
					t.Error("root span fields were altered")
				}
				if event.TraceID != traceKey || event.EventID != traceKey+":"+event.SpanID {
					t.Error("root span identity was altered")
				}
			case event.SignalType == telemetry.SignalSpan && event.SpanID == hex.EncodeToString(child.SpanId):
				label = "child"
				if event.Span == nil || event.Status != "ERROR" || event.ParentSpanID != hex.EncodeToString(root.SpanId) ||
					len(event.Events) != 1 || event.Events[0].TimeUnixNano != timestamp ||
					len(event.SpanLinks) != 1 || event.SpanLinks[0].TraceID != traceKey {
					t.Error("child span relationships or status were altered")
				}
			case event.SignalType == telemetry.SignalLog && event.Log != nil && event.Body == "correlated":
				label = "correlated log"
				if event.TraceID != traceKey || event.SpanID != hex.EncodeToString(child.SpanId) ||
					event.TimeUnixNano != timestamp || !strings.HasPrefix(event.EventID, "log:") {
					t.Error("correlated log lost context, timestamp, or identity")
				}
			case event.SignalType == telemetry.SignalLog && event.Log != nil && event.Body == "standalone":
				label, key = "standalone log", service
				if event.TraceID != "" || event.SpanID != "" || event.ObservedTimeUnixNano != timestamp {
					t.Error("standalone log fields were altered")
				}
			default:
				t.Errorf("unexpected event from test service: %s", event.EventID)
				return
			}
			if !bytes.Equal(record.Key, []byte(key)) {
				t.Errorf("%s Kafka key = %q, want %q", label, record.Key, key)
			}
			if seen[label] {
				t.Errorf("duplicate event for %s", label)
			}
			partitions[label] = record.Partition
			seen[label] = true
		})
	}
	if partitions["root"] != partitions["child"] || partitions["root"] != partitions["correlated log"] {
		t.Errorf("same-trace events did not share a Kafka partition: %v", partitions)
	}
	if dsn := os.Getenv("TRACEFLOW_INTEGRATION_POSTGRES"); dsn != "" {
		checkPersistedTrace(t, ctx, dsn, traceKey, service)
	}
}

func checkPersistedTrace(t *testing.T, ctx context.Context, dsn, traceID, service string) {
	t.Helper()
	db, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	waitFor(t, ctx, func() error {
		var root string
		var spans, failures, storedSpans int
		if err := db.QueryRow(ctx, `
			SELECT root_service, span_count, error_count,
			    (SELECT count(*) FROM spans WHERE trace_id=$1)
			FROM traces WHERE trace_id=$1
		`, traceID).Scan(&root, &spans, &failures, &storedSpans); err != nil {
			return err
		}
		if root != service || spans != 2 || failures != 1 || storedSpans != 2 {
			return fmt.Errorf("root=%q spans=%d errors=%d stored=%d", root, spans, failures, storedSpans)
		}
		return nil
	})
}

func TestBrokerOutage(t *testing.T) {
	if os.Getenv("TRACEFLOW_INTEGRATION_OUTAGE") == "" {
		t.Skip("run make test-outage with Kafka stopped and the ingestor running")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	conn := connect(t)
	checkHTTP(t, ctx, "/healthz", http.StatusOK)
	checkHTTP(t, ctx, "/readyz", http.StatusServiceUnavailable)

	client := traceservice.NewTraceServiceClient(conn)
	traceID := make([]byte, 16)
	rand.Read(traceID)
	start := time.Now()
	_, err := client.Export(ctx, traceRequest(nil, span(traceID, 1)))
	if status.Code(err) != codes.Unavailable || !strings.Contains(status.Convert(err).Message(), "Kafka did not acknowledge") {
		t.Fatalf("export during broker outage: got %v, want explicit Kafka Unavailable", err)
	}
	if elapsed := time.Since(start); elapsed > 8*time.Second {
		t.Errorf("Kafka outage took %s to return, want at most 8s", elapsed)
	}
}

func connect(t *testing.T) *grpc.ClientConn {
	t.Helper()
	addr := os.Getenv("TRACEFLOW_INTEGRATION_OTLP")
	if addr == "" {
		t.Fatal("TRACEFLOW_INTEGRATION_OTLP is required")
	}
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func checkHTTP(t *testing.T, ctx context.Context, path string, want int) {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, os.Getenv("TRACEFLOW_INTEGRATION_DIAGNOSTICS")+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	_, _ = io.Copy(io.Discard, res.Body)
	if res.StatusCode != want {
		t.Fatalf("%s status = %d, want %d", path, res.StatusCode, want)
	}
}

func span(traceID []byte, spanByte byte) *trace.Span {
	return &trace.Span{
		TraceId: traceID, SpanId: bytes.Repeat([]byte{spanByte}, 8), Name: "checkout",
		StartTimeUnixNano: 1790000000000000001, EndTimeUnixNano: 1790000000000000009,
	}
}

func traceRequest(res *resource.Resource, spans ...*trace.Span) *traceservice.ExportTraceServiceRequest {
	return &traceservice.ExportTraceServiceRequest{ResourceSpans: []*trace.ResourceSpans{{
		Resource: res, ScopeSpans: []*trace.ScopeSpans{{
			Scope: &common.InstrumentationScope{Name: "integration-test"}, Spans: spans,
		}},
	}}}
}

func logRequest(res *resource.Resource, records ...*logs.LogRecord) *logservice.ExportLogsServiceRequest {
	return &logservice.ExportLogsServiceRequest{ResourceLogs: []*logs.ResourceLogs{{
		Resource: res, ScopeLogs: []*logs.ScopeLogs{{
			Scope: &common.InstrumentationScope{Name: "integration-test"}, LogRecords: records,
		}},
	}}}
}

func textValue(value string) *common.AnyValue {
	return &common.AnyValue{Value: &common.AnyValue_StringValue{StringValue: value}}
}
