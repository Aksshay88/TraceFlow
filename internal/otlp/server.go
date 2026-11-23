// Package otlp serves the official OTLP gRPC trace and log export services.
package otlp

import (
	"context"
	"errors"
	"log/slog"
	"time"

	logs "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	trace "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"traceflow/internal/telemetry"
)

const maxConcurrentExports = 8

// Publisher acknowledges an export once all of its records reach Kafka.
type Publisher interface {
	Publish(context.Context, []telemetry.Record) error
}

// NewServer configures the receiver and registers both signal types.
func NewServer(publisher Publisher, logger *slog.Logger, timeout time.Duration) *grpc.Server {
	receiver := &receiver{publisher: publisher, logger: logger, timeout: timeout}
	slots := make(chan struct{}, maxConcurrentExports)
	server := grpc.NewServer(
		grpc.MaxRecvMsgSize(telemetry.MaxRequestBytes),
		grpc.MaxConcurrentStreams(32),
		grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
			select {
			case slots <- struct{}{}:
				defer func() { <-slots }()
				return handler(ctx, req)
			default:
				logger.Warn("OTLP export throttled")
				return nil, status.Error(codes.Unavailable, "ingestor is at capacity")
			}
		}),
	)
	trace.RegisterTraceServiceServer(server, &traceService{receiver: receiver})
	logs.RegisterLogsServiceServer(server, &logsService{receiver: receiver})
	return server
}

type traceService struct {
	trace.UnimplementedTraceServiceServer
	*receiver
}

func (s *traceService) Export(ctx context.Context, req *trace.ExportTraceServiceRequest) (*trace.ExportTraceServiceResponse, error) {
	records, err := telemetry.NormalizeTraces(req.GetResourceSpans())
	if err := s.finishExport(ctx, telemetry.SignalSpan, records, err); err != nil {
		return nil, err
	}
	return &trace.ExportTraceServiceResponse{}, nil
}

type logsService struct {
	logs.UnimplementedLogsServiceServer
	*receiver
}

func (s *logsService) Export(ctx context.Context, req *logs.ExportLogsServiceRequest) (*logs.ExportLogsServiceResponse, error) {
	records, err := telemetry.NormalizeLogs(req.GetResourceLogs())
	if err := s.finishExport(ctx, telemetry.SignalLog, records, err); err != nil {
		return nil, err
	}
	return &logs.ExportLogsServiceResponse{}, nil
}

type receiver struct {
	publisher Publisher
	logger    *slog.Logger
	timeout   time.Duration
}

func (r *receiver) finishExport(ctx context.Context, signal string, records []telemetry.Record, validationErr error) error {
	if validationErr != nil {
		code := codes.InvalidArgument
		if errors.Is(validationErr, telemetry.ErrLimitExceeded) {
			code = codes.ResourceExhausted
		}
		r.logger.Warn("OTLP export rejected", "signal", signal, "code", code.String(), "reason", validationErr.Error())
		return status.Error(code, validationErr.Error())
	}
	if len(records) == 0 {
		return nil
	}
	publishCtx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	start := time.Now()
	if err := r.publisher.Publish(publishCtx, records); err != nil {
		r.logger.Warn("Kafka publish failed", "signal", signal, "records", len(records), "duration_ms", time.Since(start).Milliseconds(), "error", err)
		if ctx.Err() != nil {
			return status.FromContextError(ctx.Err()).Err()
		}
		return status.Error(codes.Unavailable, "Kafka did not acknowledge the telemetry export")
	}
	r.logger.Info("OTLP export accepted", "signal", signal, "records", len(records), "publish_duration_ms", time.Since(start).Milliseconds())
	return nil
}
