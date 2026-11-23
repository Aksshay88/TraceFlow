package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"traceflow/internal/config"
	"traceflow/internal/kafka"
	"traceflow/internal/processor"
	"traceflow/internal/storage/postgres"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(logger); err != nil {
		logger.Error("processor failed", "error", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	store, err := postgres.Open(ctx, cfg.PostgresDSN)
	if err != nil {
		return err
	}
	defer store.Close()

	migrateCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	err = store.Migrate(migrateCtx)
	cancel()
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return fmt.Errorf("migrate PostgreSQL: %w", err)
	}

	consumer, err := kafka.NewConsumer(cfg.KafkaBrokers, kafka.ProcessorGroup)
	if err != nil {
		return err
	}
	defer consumer.Close()
	producer, err := kafka.NewProducer(cfg.KafkaBrokers)
	if err != nil {
		return err
	}
	defer producer.Close()

	logger.Info("trace processor started", "group", kafka.ProcessorGroup, "topic", kafka.TelemetryTopic)
	if err := processor.Run(ctx, consumer, store, producer, logger); err != nil {
		return err
	}
	logger.Info("trace processor shutting down")
	return nil
}
