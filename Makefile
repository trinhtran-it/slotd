SHELL := /bin/bash
.DEFAULT_GOAL := help

# Local overrides (git-ignored). See .env.example. Every key in .env is
# exported to commands such as `make api`.
ifneq (,$(wildcard .env))
include .env
export $(shell sed -n 's/^\([A-Za-z_][A-Za-z0-9_]*\)=.*/\1/p' .env)
endif

DATABASE_URL ?= postgres://slotd:slotd@localhost:5432/slotd?sslmode=disable
export DATABASE_URL
# Local runs export traces to the Jaeger in docker compose (unset to disable).
OTEL_EXPORTER_OTLP_ENDPOINT ?= http://localhost:4318
export OTEL_EXPORTER_OTLP_ENDPOINT

# Pinned tool versions. Tools run via `go run pkg@version` so they stay out of go.mod.
GOOSE_VERSION       := v3.30.2
GOVULNCHECK_VERSION := v1.10.0
BENCHSTAT_VERSION   := v0.0.0-20261117185222-4febdb082b2c
GOOSE               := go run github.com/pressly/goose/v3/cmd/goose@$(GOOSE_VERSION)
GOVULNCHECK         := go run golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK_VERSION)
BENCHSTAT           := go run golang.org/x/perf/cmd/benchstat@$(BENCHSTAT_VERSION)
# golangci-lint is a prebuilt binary (upstream advises against `go run`); keep in sync with CI.
GOLANGCI_LINT       ?= golangci-lint

.PHONY: help
help: ## Show this help
	@awk 'BEGIN {FS = ":.*##"} /^[a-zA-Z_-]+:.*##/ {printf "  \033[36m%-10s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST)

.PHONY: up
up: ## Start local dependencies (Postgres, NATS, Jaeger, Prometheus, Grafana)
	docker compose up -d --wait

.PHONY: down
down: ## Stop the stack, including demo containers (keeps volumes)
	docker compose --profile app down

.PHONY: reset
reset: ## Stop the stack and delete its volumes
	docker compose --profile app down -v

.PHONY: migrate
migrate: ## Apply database migrations
	$(GOOSE) -dir migrations postgres "$(DATABASE_URL)" up

.PHONY: api
api: ## Run the API locally (needs `make up migrate`)
	go run ./cmd/api

.PHONY: worker
worker: ## Run the worker locally: outbox relay, notifier, job scheduler (needs `make up migrate`)
	go run ./cmd/worker

.PHONY: gen
gen: ## Regenerate sqlc queries and OpenAPI types (go:generate, pinned versions)
	go generate ./...

.PHONY: lint
lint: ## Run golangci-lint
	$(GOLANGCI_LINT) run ./...

.PHONY: test
test: ## Run unit tests with the race detector
	go test -race -count=1 ./...

.PHONY: test-int
test-int: ## Run unit + integration tests (needs Docker for testcontainers)
	go test -race -count=1 -tags=integration ./...

# Coverage of internal/ by unit + integration tests, excluding generated code
# (sqlc, oapi-codegen) and test helpers.
.PHONY: cover
cover: ## Unit + integration tests with coverage; writes coverage.out and prints the total
	go test -race -count=1 -tags=integration -covermode=atomic -coverpkg=./internal/... -coverprofile=coverage.raw ./...
	grep -v -E '/internal/platform/db/sqlc/|/internal/httpapi/api\.gen\.go|/dbtest/|/natstest/' coverage.raw > coverage.out
	@rm -f coverage.raw
	@go tool cover -func=coverage.out | tail -1

.PHONY: bench
bench: ## Run benchmarks (pure code; see bench-locking for database ones)
	go test -run='^$$' -bench=. -benchmem ./...

.PHONY: stress
stress: ## Concurrency proof: 1000 concurrent holds on one slot, 20 runs, race detector
	go test -race -count=20 -tags=integration -run '^TestHold_ConcurrentSameSlot_ExactlyOneWins$$' -v ./internal/booking/ | grep -E '^(--- |ok|FAIL)'

.PHONY: bench-locking
bench-locking: ## ADR-002: benchmark double-booking strategies against real Postgres
	go test -tags=integration -run '^$$' -bench BenchmarkLocking -benchtime 2s -count 6 ./internal/booking/ | tee bench-locking.out
	$(BENCHSTAT) bench-locking.out

.PHONY: bench-jobs
bench-jobs: ## ADR-004: job queue throughput (no-op jobs) against real Postgres
	go test -tags=integration -run '^$$' -bench BenchmarkScheduler_Throughput -benchtime 5000x -count 3 ./internal/scheduler/

.PHONY: vuln
vuln: ## Scan dependencies and stdlib for known vulnerabilities
	$(GOVULNCHECK) ./...

.PHONY: load
load: ## k6 load tests against a running api (make api): read-heavy slot listing, then the 500-VU hot slot
	k6 run loadtest/slots.js
	ulimit -n 10240 && k6 run loadtest/hot_slot.js

.PHONY: image
image: ## Build the slotd image (distroless, non-root; api, worker, migrate)
	docker build -t slotd:local .

.PHONY: demo
demo: ## Build the image, run migrate + api + worker in Docker, then the scripted end-to-end demo (after make up)
	docker compose --profile app up -d --build migrate api worker
	./scripts/demo.sh
