GO ?= go
GOFMT ?= gofmt
COMPOSE ?= docker compose
WAIT_TIMEOUT ?= 120
TRACEFLOW_INTEGRATION_BROKER ?= 127.0.0.1:19092
TRACEFLOW_INTEGRATION_OTLP ?= 127.0.0.1:4317
TRACEFLOW_INTEGRATION_DIAGNOSTICS ?= http://127.0.0.1:8081
TRACEFLOW_INTEGRATION_QUERY_API ?= http://127.0.0.1:8080
TRACEFLOW_INTEGRATION_POSTGRES ?= postgres://traceflow:traceflow@127.0.0.1:5432/traceflow?sslmode=disable

.DEFAULT_GOAL := check
.PHONY: check fmt fmt-check lint test test-race test-integration test-outage test-recovery build compose-check up down smoke

check: fmt-check lint test test-race build compose-check

fmt:
	$(GOFMT) -w cmd internal demo migrations tests

fmt-check:
	@files=$$($(GOFMT) -l cmd internal demo migrations tests) && \
		if [ -n "$$files" ]; then printf 'Run make fmt for:\n%s\n' "$$files"; exit 1; fi

lint:
	$(GO) vet ./...

test:
	$(GO) test ./...

test-race:
	$(GO) test -race ./...

test-integration:
	@TRACEFLOW_INTEGRATION_BROKER="$(TRACEFLOW_INTEGRATION_BROKER)" \
	TRACEFLOW_INTEGRATION_OTLP="$(TRACEFLOW_INTEGRATION_OTLP)" \
	TRACEFLOW_INTEGRATION_DIAGNOSTICS="$(TRACEFLOW_INTEGRATION_DIAGNOSTICS)" \
	TRACEFLOW_INTEGRATION_POSTGRES="$(TRACEFLOW_INTEGRATION_POSTGRES)" \
	TRACEFLOW_INTEGRATION_QUERY_API="$(TRACEFLOW_INTEGRATION_QUERY_API)" \
	$(GO) test -count=1 -timeout=180s -v -run '^(TestOTLPIngestion|TestTraceGraphIntegration|TestParquetIntegration|TestQueryAPIIntegration)$$' ./tests/integration

test-recovery:
	@TRACEFLOW_INTEGRATION_BROKER="$(TRACEFLOW_INTEGRATION_BROKER)" \
	TRACEFLOW_INTEGRATION_POSTGRES="$(TRACEFLOW_INTEGRATION_POSTGRES)" \
	$(GO) test -count=1 -timeout=210s -v -run '^Test(Processor.*Recovery|ParquetReplayRecovery)$$' ./tests/integration

test-outage:
	TRACEFLOW_INTEGRATION_OUTAGE=1 \
	TRACEFLOW_INTEGRATION_OTLP="$(TRACEFLOW_INTEGRATION_OTLP)" \
	TRACEFLOW_INTEGRATION_DIAGNOSTICS="$(TRACEFLOW_INTEGRATION_DIAGNOSTICS)" \
	$(GO) test -count=1 -timeout=30s -v -run '^TestBrokerOutage$$' ./tests/integration

build:
	$(GO) build ./...

compose-check:
	$(COMPOSE) config --quiet

up:
	$(COMPOSE) up -d --build --wait --wait-timeout $(WAIT_TIMEOUT)

down:
	$(COMPOSE) down

smoke: compose-check up
	$(COMPOSE) ps
