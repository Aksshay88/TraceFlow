package otlp

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	logservice "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	traceservice "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	common "go.opentelemetry.io/proto/otlp/common/v1"
	logs "go.opentelemetry.io/proto/otlp/logs/v1"
	trace "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"traceflow/internal/telemetry"
)

func TestOversizedRequestAndEmptyExport(t *testing.T) {
	conn := receiverClient(t, publishFunc(func(context.Context, []telemetry.Record) error {
		t.Error("oversized or empty request reached publisher")
		return nil
	}), time.Second)
	client := logservice.NewLogsServiceClient(conn)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	oversized := &logservice.ExportLogsServiceRequest{ResourceLogs: []*logs.ResourceLogs{{
		ScopeLogs: []*logs.ScopeLogs{{LogRecords: []*logs.LogRecord{{
			Body: &common.AnyValue{Value: &common.AnyValue_StringValue{StringValue: strings.Repeat("x", telemetry.MaxRequestBytes)}},
		}}}},
	}}}
	if _, err := client.Export(ctx, oversized); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("oversize export error = %v, want ResourceExhausted", err)
	}
	if _, err := client.Export(ctx, &logservice.ExportLogsServiceRequest{}); err != nil {
		t.Fatalf("empty export failed: %v", err)
	}
}

func TestAdmissionLimit(t *testing.T) {
	entered := make(chan struct{}, maxConcurrentExports)
	release := make(chan struct{})
	conn := receiverClient(t, publishFunc(func(ctx context.Context, _ []telemetry.Record) error {
		entered <- struct{}{}
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}), 10*time.Second)
	client := traceservice.NewTraceServiceClient(conn)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	req := oneSpan()
	var inflight sync.WaitGroup
	for range maxConcurrentExports {
		inflight.Go(func() {
			if _, err := client.Export(ctx, req); err != nil {
				t.Errorf("admitted export failed: %v", err)
			}
		})
	}
	defer inflight.Wait()
	defer close(release)

	for range maxConcurrentExports {
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal("exports did not reach publisher")
		}
	}
	if _, err := client.Export(ctx, req); status.Code(err) != codes.Unavailable {
		t.Fatalf("throttled export error = %v, want retryable Unavailable", err)
	}
}

func TestPublishTimeout(t *testing.T) {
	conn := receiverClient(t, publishFunc(func(ctx context.Context, _ []telemetry.Record) error {
		<-ctx.Done()
		return ctx.Err()
	}), 20*time.Millisecond)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()

	client := traceservice.NewTraceServiceClient(conn)
	if _, err := client.Export(ctx, oneSpan()); status.Code(err) != codes.Unavailable {
		t.Fatalf("publish timeout error = %v, want Unavailable", err)
	}
}

type publishFunc func(context.Context, []telemetry.Record) error

func (f publishFunc) Publish(ctx context.Context, records []telemetry.Record) error {
	return f(ctx, records)
}

func receiverClient(t *testing.T, publisher Publisher, timeout time.Duration) *grpc.ClientConn {
	t.Helper()
	listener := bufconn.Listen(1 << 20)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	server := NewServer(publisher, logger, timeout)
	t.Cleanup(server.Stop)
	go func() { _ = server.Serve(listener) }()

	conn, err := grpc.NewClient("passthrough:///ingestor",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func oneSpan() *traceservice.ExportTraceServiceRequest {
	return &traceservice.ExportTraceServiceRequest{ResourceSpans: []*trace.ResourceSpans{{
		ScopeSpans: []*trace.ScopeSpans{{Spans: []*trace.Span{{
			TraceId: bytes.Repeat([]byte{1}, 16), SpanId: bytes.Repeat([]byte{1}, 8),
			Name: "test", StartTimeUnixNano: 1, EndTimeUnixNano: 2,
		}}}},
	}}}
}
