package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"traceflow/internal/config"
	"traceflow/internal/kafka"
	"traceflow/internal/storage/parquet"
	"traceflow/internal/storage/postgres"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(logger); err != nil {
		logger.Error("Parquet writer failed", "error", err)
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
	directory := os.Getenv("PARQUET_DATA_DIR")
	if strings.TrimSpace(directory) == "" {
		directory = "./data/telemetry"
	}
	store, err := postgres.Open(ctx, cfg.PostgresDSN)
	if err != nil {
		return err
	}
	defer store.Close()

	startupCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := store.Migrate(startupCtx); err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return fmt.Errorf("migrate PostgreSQL: %w", err)
	}
	writer, err := parquet.Open(startupCtx, directory, store)
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return err
	}
	cancel()
	defer writer.Close()

	consumer, err := kafka.NewParquetConsumer(cfg.KafkaBrokers, kafka.ParquetGroup)
	if err != nil {
		return err
	}
	defer consumer.Close()
	producer, err := kafka.NewProducer(cfg.KafkaBrokers)
	if err != nil {
		return err
	}
	defer producer.Close()

	logger.Info("Parquet writer started", "group", kafka.ParquetGroup, "directory", directory)
	if err := parquet.Run(ctx, consumer, writer, producer, logger); err != nil {
		return err
	}
	logger.Info("Parquet writer shutting down")
	return nil
}
