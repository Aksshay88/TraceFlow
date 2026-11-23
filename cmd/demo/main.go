package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"traceflow/internal/demo"
	"traceflow/internal/demo/paymentpb"
	"traceflow/internal/kafka"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if len(os.Args) != 2 {
		logger.Error("expected one demo service role")
		os.Exit(1)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1], logger); err != nil {
		logger.Error("demo service failed", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, role string, logger *slog.Logger) error {
	switch role {
	case "gateway", "order", "payment", "inventory", "notification":
	default:
		return fmt.Errorf("unknown demo role %q", role)
	}

	telemetry, err := demo.NewInstrumentation(ctx, "demo-"+role, env("DEMO_OTLP_ENDPOINT", "127.0.0.1:4317"))
	if err != nil {
		return err
	}
	defer func() {
		shutdown, cancel := context.WithTimeout(context.Background(), 4*time.Second)
		defer cancel()
		if err := telemetry.Shutdown(shutdown); err != nil {
			logger.Warn("demo telemetry shutdown failed", "error", err)
		}
	}()
	switch role {
	case "gateway":
		return serveHTTP(ctx, demo.Gateway(env("DEMO_ORDER_URL", "http://127.0.0.1:8081/orders"), telemetry.Log))
	case "payment":
		return servePayment(ctx, telemetry.Log)
	}

	dsn := os.Getenv("POSTGRES_DSN")
	if strings.TrimSpace(dsn) == "" {
		return errors.New("POSTGRES_DSN is required")
	}
	startup, cancel := context.WithTimeout(ctx, 10*time.Second)
	db, err := demo.OpenDatabase(startup, dsn)
	cancel()
	if err != nil {
		return err
	}
	defer db.Close()
	brokers := strings.Split(env("KAFKA_BROKERS", "127.0.0.1:19092"), ",")
	if role == "order" {
		payments, err := grpc.NewClient(env("DEMO_PAYMENT_ADDR", "127.0.0.1:50051"),
			grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithStatsHandler(otelgrpc.NewClientHandler()))
		if err != nil {
			return err
		}
		defer payments.Close()
		producer, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.AllowAutoTopicCreation(),
			kgo.RequiredAcks(kgo.AllISRAcks()), kgo.RecordRetries(2), kgo.RecordDeliveryTimeout(3*time.Second),
			kgo.MaxBufferedRecords(128))
		if err != nil {
			return err
		}
		defer producer.Close()
		return serveHTTP(ctx, demo.OrderService(db, paymentpb.NewPaymentClient(payments), producer, telemetry.Log))
	}
	consumer, err := kafka.NewTopicConsumer(brokers, demo.OrderTopic, "traceflow-demo-"+role)
	if err != nil {
		return err
	}
	defer consumer.Close()
	err = demo.RunWorker(ctx, role, consumer, db, telemetry)
	if errors.Is(err, demo.ErrInjectedCrash) {
		// Flush completed evidence before terminating without a Kafka commit.
		flushCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		if err := telemetry.Flush(flushCtx); err != nil {
			logger.Warn("crash evidence flush failed", "error", err)
		}
		cancel()
		logger.Error("inventory worker exiting before committing the order")
		os.Exit(75)
	}
	return err
}

func serveHTTP(ctx context.Context, handler http.Handler) error {
	server := &http.Server{
		Addr: env("DEMO_HTTP_ADDR", ":8080"), Handler: handler,
		ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 4 * time.Second,
		WriteTimeout: 8 * time.Second, IdleTimeout: 15 * time.Second,
		MaxHeaderBytes: 8 << 10,
	}
	done := make(chan error, 1)
	go func() { done <- server.ListenAndServe() }()
	select {
	case err := <-done:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return server.Shutdown(shutdown)
	}
}

func servePayment(ctx context.Context, logger *slog.Logger) error {
	listener, err := net.Listen("tcp", env("DEMO_GRPC_ADDR", ":50051"))
	if err != nil {
		return err
	}
	defer listener.Close()
	server := grpc.NewServer(grpc.StatsHandler(otelgrpc.NewServerHandler()), grpc.MaxRecvMsgSize(4096))
	paymentpb.RegisterPaymentServer(server, demo.PaymentService{Log: logger})
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		timer := time.AfterFunc(5*time.Second, server.Stop)
		defer timer.Stop()
		server.GracefulStop()
		return nil
	}
}

func env(key, fallback string) string {
	value := os.Getenv(key)
	if value == "" {
		return fallback
	}
	return value
}
