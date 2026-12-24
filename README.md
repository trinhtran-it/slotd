# slotd

[![ci](https://github.com/trinhtran-it/slotd/actions/workflows/ci.yml/badge.svg)](https://github.com/trinhtran-it/slotd/actions/workflows/ci.yml)

A booking engine in Go that guarantees no double bookings under concurrency, with a
transactional outbox, a Postgres-backed delayed-job scheduler and end-to-end observability.

> **Status:** Phase 5 (observability and performance): one trace follows a booking from
> the HTTP request through the outbox and NATS to the email handler. Prometheus metrics and
> a Grafana dashboard are included, and the load tests below are measured.
> Final polish comes next.

## Design notes

- **Business rule:** one booking per slot, enforced by a PostgreSQL exclusion constraint
  and conditional updates.
- **Domain events:** every state change writes its event to an outbox table in the same
  transaction, so an event is never lost. The broker drops repeats by message ID, and the
  consumer records each event ID it has handled, so a redelivered event has no effect.
- **Failures:** consumers retry with backoff, then move the event to a dead-letter queue
  instead of blocking or dropping it.
- **Proof:** 1,000 concurrent requests for one slot give exactly one winner, verified 20
  times under Go's race detector (below).

Details in [How it works](#how-it-works) and the [architecture decisions](#architecture-decisions).

## The proof

1000 goroutines released at the same instant try to hold the same slot. Exactly one wins;
the other 999 get `ErrSlotTaken`. Repeated 20 times under the race detector:

```sh
make stress   # go test -race -count=20 -run TestHold_ConcurrentSameSlot_ExactlyOneWins
```

```
--- PASS: TestHold_ConcurrentSameSlot_ExactlyOneWins (0.52s)   × 20
ok   github.com/trinhtran-it/slotd/internal/booking
```

Further tests check the invariant itself rather than a count (200 racing,
partially overlapping holds leave zero overlapping active bookings), 100 concurrent
confirms of one hold (exactly one succeeds), and confirm racing cancel (never ends in an
illegal state). Why an exclusion constraint, and why `ON CONFLICT DO NOTHING` rather than
a plain `INSERT`: [ADR-002](docs/adr/002-preventing-double-booking.md), with benchmarks.

## Results

Measured with k6 against the real stack on one laptop (Apple M2; Postgres, NATS and the
observability stack in Docker; k6 on the same machine). Each figure is the median of 3
runs from a fresh database. [docs/performance.md](docs/performance.md) has the method,
ranges, profiles and findings.

| Scenario | DB pool | req/s | p50 | p95 | p99 | Errors |
|---|---|---|---|---|---|---|
| Slot listing (read-heavy), 50 VUs | 8 (default) | 2,346 | 19 ms | 33 ms | 57 ms | 0 |
| Slot listing (read-heavy), 50 VUs | 32 | 3,351 | 13 ms | 26 ms | 43 ms | 0 |
| Hot slot: 500 VUs fight for one slot | 8 (default) | 1,122 | 426 ms | 591 ms | 693 ms | 0 |
| Hot slot: 500 VUs fight for one slot | 32 | 1,712 | 270 ms | 410 ms | 465 ms | 0 |

- **Hot slot:** every run ended with exactly **one winner per slot**. Every loser got
  `409 slot_taken`; there were no 5xx or timeouts.
- **Pool size:** the pool metrics showed that under contention requests queue for one of 8
  connections. With 32 connections throughput rises by 53% and p99 drops by a third;
  beyond that, Postgres becomes the limit. Set it with `pool_max_conns` in `DATABASE_URL`.

| Go benchmark (`availability.Slots`, 31 days of 30-min slots) | before | after | |
|---|---|---|---|
| 50 bookings | 125 µs | 20 µs | −84% |
| 450 bookings | 634 µs | 20 µs | −97% |

What changed: slot × booking overlap tests were replaced by a single sorted sweep, and a
randomized test checks it against the old code. benchstat output and the trade-off
(+30 KB allocated per call) are in [docs/performance.md](docs/performance.md#go-benchmark-slot-computation).

**One trace from request to email:** API spans, every SQL query by its sqlc name, the
relay's publish, then the consumer and the email it sends.

![Jaeger trace: POST /v1/bookings → SQL → publish → process → send email](docs/images/trace-request-to-email.png)

**Dashboard:** `deploy/grafana/dashboards/slotd-overview.json`, provisioned into
Grafana. The screenshot was taken during the read-heavy run followed by the hot-slot run.

![Grafana: HTTP rate and latency, booking outcomes, outbox lag](docs/images/grafana-overview.png)

## Quickstart

Requirements: Go 1.26+, Docker, [golangci-lint](https://golangci-lint.run/) v2.

```sh
make up        # Postgres 16, NATS JetStream, Jaeger, Prometheus, Grafana
make migrate   # apply migrations
make api       # run the API on :8080
make worker    # in another terminal: outbox relay, notifier (logs a mock email per event), job scheduler
make help      # all targets
```

### Try it

```sh
# 1. Create a provider in Berlin
PID=$(curl -s -X POST localhost:8080/v1/providers -H 'Content-Type: application/json' \
  -d '{"name":"Dr. Example","timezone":"Europe/Berlin"}' | jq -r .id)

# 2. Mondays 09:00-12:00, Berlin wall-clock time
curl -s -X PUT localhost:8080/v1/providers/$PID/availability -H 'Content-Type: application/json' \
  -d '{"rules":[{"weekday":"monday","start":"09:00","end":"12:00"}]}'

# 3. Free one-hour slots on a Monday (use --data-urlencode: "+" in offsets must be escaped)
curl -s -G localhost:8080/v1/providers/$PID/slots \
  --data-urlencode from=2030-01-07T00:00:00+01:00 \
  --data-urlencode to=2030-01-08T00:00:00+01:00 -d duration=60 | jq

# 4. Hold 10:00 Berlin (09:00Z). Resending with the same key replays the response;
#    a new key gets 409 slot_taken.
BID=$(curl -s -X POST localhost:8080/v1/bookings -H 'Content-Type: application/json' \
  -H "Idempotency-Key: $(uuidgen)" \
  -d "{\"provider_id\":\"$PID\",\"customer_id\":\"$(uuidgen)\",\"start\":\"2030-01-07T09:00:00Z\",\"duration\":60}" | jq -r .id)

# 5. Confirm it (within the 10-minute hold), then cancel to free the slot
curl -s -X POST localhost:8080/v1/bookings/$BID/confirm -H "Idempotency-Key: $(uuidgen)" | jq .status
curl -s -X POST localhost:8080/v1/bookings/$BID/cancel | jq .status
```

| Service | URL |
|---|---|
| API | http://localhost:8080 (`/healthz`, `/readyz`) |
| Postgres | `postgres://slotd:slotd@localhost:5432/slotd` |
| NATS | `nats://localhost:4222` (monitor: http://localhost:8222) |
| Jaeger UI | http://localhost:16686 (`make api`/`make worker` export traces) |
| Prometheus | http://localhost:9090 (scrapes both admin ports) |
| Grafana | http://localhost:3000 → dashboard "slotd overview" |
| Admin (private) | api `127.0.0.1:6060`, worker `127.0.0.1:6061`: `/metrics`, `/debug/pprof/` |

Configuration is environment variables only, validated at startup (see `.env.example`).

## API

Contract: [`api/openapi.yaml`](api/openapi.yaml). Types and routing are generated from it with oapi-codegen.

| Method | Path | Purpose |
|---|---|---|
| POST | `/v1/providers` | create provider |
| PUT | `/v1/providers/{id}/availability` | replace weekly rules |
| GET | `/v1/providers/{id}/slots?from=&to=&duration=` | list free slots |
| POST | `/v1/bookings` | hold a time range (`Idempotency-Key` required) |
| POST | `/v1/bookings/{id}/confirm` | confirm a hold (`Idempotency-Key` required) |
| POST | `/v1/bookings/{id}/cancel` | cancel (key optional) |
| GET | `/v1/bookings/{id}` | read booking |

Errors are RFC 9457 `application/problem+json` with a stable `code`
(`invalid_input`, `not_found`, `slot_taken`, `hold_expired`, `invalid_transition`, …) and
the request ID.

**Idempotency keys** (`Idempotency-Key` header on POST):

| Situation | Response |
|---|---|
| New key | execute, store the response |
| Same key, same request, completed | replay stored response, `Idempotent-Replayed: true` |
| Same key, same request, still running | `409 idempotency_in_progress` |
| Same key, different request | `422 idempotency_key_reused` |
| First attempt returned 5xx | key released, retry executes again |

"Same request" compares method, path and the JSON body in canonical form, so key order
and whitespace don't matter. A key whose owner crashed is taken over after a 2-minute lease.

## How it works

- **No double booking:** a Postgres exclusion constraint
  (`EXCLUDE USING gist (provider_id WITH =, during WITH &&) WHERE status IN ('held','confirmed')`)
  rejects overlapping active bookings, so concurrent holds can't both succeed. Holds insert
  with `ON CONFLICT DO NOTHING`: a plain `INSERT` of conflicting ranges can deadlock under
  concurrency ([ADR-002](docs/adr/002-preventing-double-booking.md)).
- **No read-then-write races on transitions:** confirm and cancel are single conditional
  `UPDATE … WHERE status = 'held' AND hold_expires_at > now() RETURNING …`. Only when no row
  matches is the booking read, to return the precise error (`hold_expired`,
  `invalid_transition`, `not_found`).
- **Events without dual writes:** each change and its event (`booking.held.v1`,
  `.confirmed`, `.cancelled`, `.expired`, `.reminder_due`) commit in one transaction via an outbox table.
  The worker's relay claims rows with `FOR UPDATE SKIP LOCKED`, publishes to JetStream
  with `Nats-Msg-Id` = outbox id (broker dedup) and is woken by `LISTEN/NOTIFY` (2–14 ms
  commit-to-publish locally). The notifier deduplicates through an inbox table, retries
  with backoff and dead-letters to a `DLQ` stream.
  [ADR-003](docs/adr/003-transactional-outbox.md) covers the failure cases and the tests
  that prove them.
- **Holds expire on time:** the hold transaction also enqueues an `expire_hold` job at
  `hold_expires_at`, which marks the hold `expired` and emits `booking.expired`. The
  exclusion constraint can't reference `now()`, so a lapsed hold could otherwise keep
  blocking its range: a new hold first expires lapsed overlapping holds in its own
  transaction, and slot listing ignores them.
- **Delayed jobs in Postgres:** a `jobs` table claimed with `FOR UPDATE SKIP LOCKED` under a
  lease. Each worker runs a pool of goroutines with:
  - a per-job timeout and panic recovery;
  - retries with exponential backoff and jitter, then `dead`;
  - a reaper that requeues jobs whose worker died;
  - a graceful drain on shutdown.

  Jobs are enqueued in the same transaction as their cause:
  - `expire_hold` with the hold;
  - `send_reminder`, 24 h before start, with the confirmation;
  - hourly purges of old idempotency keys, outbox/inbox rows and finished jobs.

  Handlers are idempotent conditional UPDATEs, because delivery is at-least-once. A test
  SIGKILLs one of three worker processes mid-run, and every job still completes.
  [ADR-004](docs/adr/004-postgres-job-queue.md) covers why Postgres rather than Redis or
  NATS, with throughput numbers.
- **Slots are computed, never stored:** availability windows minus active bookings, in the
  pure package `internal/availability`.
- **DST-correct:** rules are wall-clock times in the provider's IANA zone. A 09:00–17:00 rule
  stays 09:00–17:00 local on transition days. Boundaries in a skipped hour snap to the
  transition, and a repeated hour is covered both times. Table-driven tests cover Europe/Berlin
  spring-forward and fall-back.
- **Observability:**
  - **Tracing:** `otelhttp` and `otelpgx` produce the spans; SQL spans are named after their
    sqlc query.
  - **Across processes:** the request's trace context is stored with each outbox row, set as
    a NATS header by the relay and picked up by the consumer. So one trace spans
    API → Postgres → relay → NATS → email, and a test checks the parent chain.
  - **Logs:** carry `trace_id`.
  - **Metrics:** Prometheus covers HTTP latency per route, booking outcomes
    (won/conflict/expired/…), outbox lag, job queue depth and lag, job duration, and the DB
    pool.
  - **Admin port:** metrics and pprof are served only on a separate loopback port; a test
    checks that the public port returns 404 for them.
- **Production basics:** typed config with fail-fast validation, JSON `slog` with request IDs,
  graceful shutdown that drains in-flight requests, liveness vs readiness probes.

## Development

```sh
make lint       # golangci-lint
make test       # unit tests, race detector
make test-int   # + integration tests against real Postgres (testcontainers; needs Docker)
make stress     # the 1000-goroutine proof, 20 runs, -race
make bench-locking  # ADR-002 benchmarks
make bench-jobs     # ADR-004 job queue throughput
make bench      # Go benchmarks (slot computation); compare runs with benchstat
make load       # k6: read-heavy slot listing + 500-VU hot slot (needs make api, k6)
make gen        # regenerate sqlc + OpenAPI code after editing queries/ or api/openapi.yaml
make vuln       # govulncheck
```

## Layout

```
cmd/api/                  HTTP server binary
cmd/worker/               outbox relay + scheduler + consumers
internal/availability/    pure slot computation (no DB)
internal/booking/         domain, service, Postgres store
internal/httpapi/         HTTP handlers, error mapping (generated server in api.gen.go)
internal/idempotency/     Idempotency-Key middleware + Postgres store
internal/events/          event envelope and payloads (shared by producer and consumers)
internal/outbox/          writer (same-transaction enqueue) + relay to JetStream
internal/notify/          notification consumer: inbox dedup, retry, DLQ
internal/scheduler/       delayed-job queue: claim, worker pool, retries, reaper, periodic jobs
internal/platform/        config, logging, db (+ sqlc), httpx, natsx, telemetry (OTel + admin server)
migrations/               goose SQL migrations (embedded)
queries/                  sqlc query files
api/openapi.yaml          API contract
deploy/                   Prometheus config, Grafana provisioning and dashboards
docs/adr/                 architecture decision records
loadtest/                 k6 scenarios: slot listing, hot slot
```

## Architecture decisions

- [ADR-001: Modular monolith with two binaries](docs/adr/001-modular-monolith-two-binaries.md)
- [ADR-002: Preventing double booking](docs/adr/002-preventing-double-booking.md)
- [ADR-003: Transactional outbox for domain events](docs/adr/003-transactional-outbox.md)
- [ADR-004: Postgres-backed delayed-job queue](docs/adr/004-postgres-job-queue.md)
