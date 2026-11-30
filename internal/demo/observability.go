package demo

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"time"

	"go.opentelemetry.io/contrib/bridges/otelslog"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploggrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

type Instrumentation struct {
	Log    *slog.Logger
	traces *sdktrace.TracerProvider
	logs   *sdklog.LoggerProvider
}

func NewInstrumentation(ctx context.Context, service, endpoint string) (*Instrumentation, error) {
	traces, err := otlptracegrpc.New(ctx, otlptracegrpc.WithEndpoint(endpoint), otlptracegrpc.WithInsecure())
	if err != nil {
		return nil, err
	}
	logs, err := otlploggrpc.New(ctx, otlploggrpc.WithEndpoint(endpoint), otlploggrpc.WithInsecure())
	if err != nil {
		_ = traces.Shutdown(ctx)
		return nil, err
	}
	attrs := []attribute.KeyValue{attribute.String("service.name", service)}
	if version := os.Getenv("DEMO_SERVICE_VERSION"); version != "" {
		attrs = append(attrs, attribute.String("service.version", version))
	}
	res := resource.NewSchemaless(attrs...)
	traceProvider := sdktrace.NewTracerProvider(sdktrace.WithResource(res),
		sdktrace.WithSampler(sdktrace.AlwaysSample()),
		sdktrace.WithBatcher(traces, sdktrace.WithBatchTimeout(200*time.Millisecond)))
	logProvider := sdklog.NewLoggerProvider(sdklog.WithResource(res),
		sdklog.WithProcessor(sdklog.NewBatchProcessor(logs, sdklog.WithExportInterval(200*time.Millisecond))))
	otel.SetTracerProvider(traceProvider)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	return &Instrumentation{
		Log:    otelslog.NewLogger("traceflow.demo", otelslog.WithLoggerProvider(logProvider)),
		traces: traceProvider, logs: logProvider,
	}, nil
}

func (i *Instrumentation) Shutdown(ctx context.Context) error {
	return errors.Join(i.traces.Shutdown(ctx), i.logs.Shutdown(ctx))
}

func (i *Instrumentation) Flush(ctx context.Context) error {
	return errors.Join(i.traces.ForceFlush(ctx), i.logs.ForceFlush(ctx))
}

func ordersHandler(handler http.HandlerFunc) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("POST /orders", otelhttp.NewHandler(handler, "POST /orders"))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	return mux
}
