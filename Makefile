GO ?= go
GOFMT ?= gofmt
COMPOSE ?= docker compose
WAIT_TIMEOUT ?= 120
TRACEFLOW_INTEGRATION_BROKER ?= 127.0.0.1:19092
TRACEFLOW_INTEGRATION_OTLP ?= 127.0.0.1:4317
TRACEFLOW_INTEGRATION_DIAGNOSTICS ?= http://127.0.0.1:8081
TRACEFLOW_INTEGRATION_DEMO ?= http://127.0.0.1:8090
DEMO_URL ?= http://127.0.0.1:$(or $(DEMO_GATEWAY_PORT),8090)
DEMO_COUNT ?= 10
DEMO_SCENARIO ?= success
TRACEFLOW_INTEGRATION_QUERY_API ?= http://127.0.0.1:8080
TRACEFLOW_INTEGRATION_POSTGRES ?= postgres://traceflow:traceflow@127.0.0.1:5432/traceflow?sslmode=disable

.DEFAULT_GOAL := check
.PHONY: check fmt fmt-check lint test test-race test-integration test-outage test-recovery test-demo build compose-check up down smoke

.PHONY: demo-success demo-failure demo-payment-timeout demo-payment-unavailable demo-duplicate-event demo-worker-crash demo-database-failure demo-delayed-processing demo-load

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
	$(GO) test -count=1 -timeout=180s -v -run '^(TestOTLPIngestion|TestTraceGraphIntegration|TestParquetIntegration|TestQueryAPIIntegration|TestReleaseComparisonIntegration|TestDependencyIntegration|TestFailureClusterIntegration)$$' ./tests/integration

test-recovery:
	@TRACEFLOW_INTEGRATION_BROKER="$(TRACEFLOW_INTEGRATION_BROKER)" \
	TRACEFLOW_INTEGRATION_POSTGRES="$(TRACEFLOW_INTEGRATION_POSTGRES)" \
	$(GO) test -count=1 -timeout=210s -v -run '^Test(Processor.*Recovery|ParquetReplayRecovery)$$' ./tests/integration

test-outage:
	TRACEFLOW_INTEGRATION_OUTAGE=1 \
	TRACEFLOW_INTEGRATION_OTLP="$(TRACEFLOW_INTEGRATION_OTLP)" \
	TRACEFLOW_INTEGRATION_DIAGNOSTICS="$(TRACEFLOW_INTEGRATION_DIAGNOSTICS)" \
	$(GO) test -count=1 -timeout=30s -v -run '^TestBrokerOutage$$' ./tests/integration

test-demo:
	@TRACEFLOW_INTEGRATION_DEMO="$(TRACEFLOW_INTEGRATION_DEMO)" \
	TRACEFLOW_INTEGRATION_QUERY_API="$(TRACEFLOW_INTEGRATION_QUERY_API)" \
	TRACEFLOW_INTEGRATION_POSTGRES="$(TRACEFLOW_INTEGRATION_POSTGRES)" \
	$(GO) test -count=1 -timeout=180s -v -run '^TestDemoScenarios$$' ./tests/integration

demo-success demo-payment-timeout demo-payment-unavailable demo-duplicate-event demo-worker-crash demo-database-failure demo-delayed-processing:
	@DEMO_URL="$(DEMO_URL)" sh demo/load-generator/run.sh "$(@:demo-%=%)" 1

demo-failure: demo-payment-timeout

demo-load:
	@DEMO_URL="$(DEMO_URL)" sh demo/load-generator/run.sh "$(DEMO_SCENARIO)" "$(DEMO_COUNT)"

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

.PHONY: demo-releases
demo-releases:
	$(COMPOSE) build demo-gateway
	sh demo/load-generator/releases.sh
