package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"traceflow/internal/config"
	"traceflow/internal/investigator"
	"traceflow/internal/query"
	"traceflow/internal/storage/duckdb"
	"traceflow/internal/storage/postgres"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(logger); err != nil {
		logger.Error("query API failed", "error", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	cfg, err := config.LoadQueryAPI()
	if err != nil {
		return err
	}
	store, err := postgres.Open(ctx, cfg.PostgresDSN)
	if err != nil {
		return err
	}
	defer store.Close()
	engine, err := duckdb.Open(cfg.ParquetDir, store)
	if err != nil {
		return err
	}
	defer engine.Close()

	var provider investigator.Provider
	if base, model := os.Getenv("OLLAMA_BASE_URL"), os.Getenv("OLLAMA_MODEL"); model != "" {
		if base == "" {
			base = "http://localhost:11434"
		}
		ollama, err := investigator.NewOllama(base, model)
		if err != nil {
			return err
		}
		provider = ollama
	}
	server := &http.Server{
		Addr:              cfg.Address,
		Handler:           query.New(store, engine, cfg.AllowedOrigins, logger, provider),
		ReadHeaderTimeout: 3 * time.Second,
		ReadTimeout:       5 * time.Second,
		WriteTimeout:      12 * time.Second,
		IdleTimeout:       30 * time.Second,
		MaxHeaderBytes:    16 << 10,
	}
	exited := make(chan error, 1)
	go func() { exited <- server.ListenAndServe() }()
	logger.Info("query API started", "address", cfg.Address)
	select {
	case err := <-exited:
		if !errors.Is(err, http.ErrServerClosed) {
			return err
		}
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			_ = server.Close()
			return err
		}
	}
	return nil
}
