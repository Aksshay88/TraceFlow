package config

import (
	"slices"
	"testing"
)

func TestLoadQueryAPI(t *testing.T) {
	t.Setenv("POSTGRES_DSN", "postgres://localhost/traceflow")
	t.Setenv("KAFKA_BROKERS", "")
	t.Setenv("QUERY_API_PORT", "")
	t.Setenv("QUERY_API_BIND_HOST", "")
	t.Setenv("PARQUET_DATA_DIR", "")
	t.Setenv("QUERY_API_ALLOWED_ORIGINS", " http://localhost:3000, https://dashboard.example ")
	got, err := LoadQueryAPI()
	if err != nil || got.Address != "127.0.0.1:8080" || got.ParquetDir != "./data/telemetry" ||
		!slices.Equal(got.AllowedOrigins, []string{"http://localhost:3000", "https://dashboard.example"}) {
		t.Fatalf("query API config = %+v, err=%v", got, err)
	}
}

func TestLoadQueryAPIRejectsNonOrigins(t *testing.T) {
	t.Setenv("POSTGRES_DSN", "postgres://localhost/traceflow")
	for _, entry := range []string{"*", "https://*.example.com", "https://example.com/app", "https://guest@example.com", "file:///tmp", "https://example.com?"} {
		t.Setenv("QUERY_API_ALLOWED_ORIGINS", entry)
		if _, err := LoadQueryAPI(); err == nil {
			t.Errorf("invalid origin %q was accepted", entry)
		}
	}
}
