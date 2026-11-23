GO ?= go
GOFMT ?= gofmt
COMPOSE ?= docker compose
WAIT_TIMEOUT ?= 120

.DEFAULT_GOAL := check
.PHONY: check fmt fmt-check lint test test-race build compose-check up down smoke

check: fmt-check lint test test-race build compose-check

fmt:
	$(GOFMT) -w cmd internal demo tests

fmt-check:
	@files=$$($(GOFMT) -l cmd internal demo tests) && \
		if [ -n "$$files" ]; then printf 'Run make fmt for:\n%s\n' "$$files"; exit 1; fi

lint:
	$(GO) vet ./...

test:
	$(GO) test ./...

test-race:
	$(GO) test -race ./...

build:
	$(GO) build ./...

compose-check:
	$(COMPOSE) config --quiet

up:
	$(COMPOSE) up -d --wait --wait-timeout $(WAIT_TIMEOUT)

down:
	$(COMPOSE) down

smoke: compose-check up
	$(COMPOSE) ps
