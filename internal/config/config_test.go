package config

import (
	"slices"
	"strings"
	"testing"
)

func TestLoad(t *testing.T) {
	t.Setenv("KAFKA_BROKERS", " kafka:9092 , 127.0.0.1:19092 ")
	const dsn = "postgres://traceflow:example@postgres:5432/traceflow?sslmode=disable"
	t.Setenv("POSTGRES_DSN", dsn)

	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"kafka:9092", "127.0.0.1:19092"}; !slices.Equal(cfg.KafkaBrokers, want) {
		t.Errorf("Kafka brokers = %v, want %v", cfg.KafkaBrokers, want)
	}
	if cfg.PostgresDSN != dsn {
		t.Error("PostgreSQL DSN was altered")
	}
}

func TestLoadInvalidEnvironment(t *testing.T) {
	tests := []struct {
		name  string
		key   string
		value string
	}{
		{name: "missing brokers", key: "KAFKA_BROKERS"},
		{name: "empty broker entry", key: "KAFKA_BROKERS", value: "kafka:9092, ,kafka2:9092"},
		{name: "blank DSN", key: "POSTGRES_DSN", value: " "},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("KAFKA_BROKERS", "kafka:9092")
			t.Setenv("POSTGRES_DSN", "postgres://postgres:5432/traceflow")
			t.Setenv(tt.key, tt.value)

			if _, err := Load(); err == nil || !strings.Contains(err.Error(), tt.key) {
				t.Errorf("Load() error = %v, want an error naming %s", err, tt.key)
			}
		})
	}
}

func TestLoadIngestor(t *testing.T) {
	t.Setenv("KAFKA_BROKERS", "kafka:9092")
	t.Setenv("INGESTOR_BIND_HOST", "")
	t.Setenv("OTLP_GRPC_PORT", "")
	t.Setenv("INGESTOR_HTTP_PORT", "")
	t.Setenv("POSTGRES_DSN", "")

	cfg, err := LoadIngestor()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.GRPCAddress != "127.0.0.1:4317" || cfg.HTTPAddress != "127.0.0.1:8081" {
		t.Fatalf("unexpected default bind addresses: %+v", cfg)
	}
	t.Setenv("INGESTOR_BIND_HOST", "::1")
	t.Setenv("OTLP_GRPC_PORT", "14317")
	cfg, err = LoadIngestor()
	if err != nil || cfg.GRPCAddress != "[::1]:14317" {
		t.Fatalf("custom bind address: %+v, %v", cfg, err)
	}
	t.Setenv("INGESTOR_HTTP_PORT", "65536")
	if _, err := LoadIngestor(); err == nil || !strings.Contains(err.Error(), "INGESTOR_HTTP_PORT") {
		t.Fatalf("out-of-range port error = %v", err)
	}
	t.Setenv("INGESTOR_HTTP_PORT", "14317")
	if _, err := LoadIngestor(); err == nil || !strings.Contains(err.Error(), "must differ") {
		t.Fatalf("duplicate ports error = %v", err)
	}
}
