# slotd

[![ci](https://github.com/trinhtran-it/slotd/actions/workflows/ci.yml/badge.svg)](https://github.com/trinhtran-it/slotd/actions/workflows/ci.yml)
[![coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/trinhtran-it/slotd/badges/coverage.json)](https://github.com/trinhtran-it/slotd/actions/workflows/ci.yml)
![Go 1.26](https://img.shields.io/badge/go-1.26-00ADD8)

A booking engine in Go that never double-books, even when 500 clients fight for the same
slot. It also keeps its database, its message broker and its delayed work consistent
through crashes, and you can trace a request from the HTTP call to the email it causes.

## The problem

Booking a time slot looks like a simple `INSERT`. It stops being simple once real traffic
arrives:

- **Concurrency.** Two people click "book" on the same 10:00 slot at the same moment. A
  "check if free, then insert" flow lets both through.
- **Retries.** A phone loses signal after sending "book", so the app retries. Without care
  the customer gets two bookings, or a confusing "slot taken" from their own first request.
- **Dual writes.** A booking must also emit an event (to send email, update calendars). If
  the process crashes between "saved" and "published", the event is lost forever. Publish
  first instead, and you announce bookings that never happened.
- **Time.** A hold must expire after 10 minutes, and a reminder must go out 24 hours before
  the start, even if the worker that was going to do it dies. Opening hours are local wall-clock
  time, so daylight-saving changes must not shift them.
- **Visibility.** When an email is late, you need to see where the time went, across two
  processes and a broker.

slotd solves each of these and proves it with tests, measurements and a design record per
decision.

## Architecture

```mermaid
flowchart LR
    client(["Client"])

    subgraph API["cmd/api"]
        http["HTTP API<br/>idempotency keys"]
    end

    subgraph PG["Postgres"]
        bookings[("bookings<br/>exclusion constraint")]
        outbox[("outbox")]
        jobs[("jobs")]
        inbox[("inbox")]
    end

    subgraph WORKER["cmd/worker"]
        relay["outbox relay"]
        sched["job scheduler<br/>expire_hold, send_reminder, purges"]
        notifier["notifier"]
    end

    nats[["NATS JetStream<br/>BOOKINGS stream, DLQ"]]
    email(["email (mock)"])

    client -->|"REST + Idempotency-Key"| http
    http -->|"one transaction: booking + event + job"| PG
    outbox -.->|"LISTEN/NOTIFY, SKIP LOCKED"| relay
    relay -->|"Nats-Msg-Id = outbox id"| nats
    nats --> notifier
    notifier -->|"dedup by event id"| inbox
    notifier --> email
    jobs -.->|"SKIP LOCKED + lease"| sched
    sched -->|"conditional UPDATE + event"| bookings
```

- **Two binaries, one codebase** ([ADR-001](docs/adr/001-modular-monolith-two-binaries.md)).
  The API answers requests and does nothing in the background. The worker relays events,
  consumes them and runs delayed jobs.
- **Postgres is the source of truth**, including for events and jobs. That is what makes
  "booking saved" and "event and job recorded" a single atomic step.
- **Telemetry:** every span goes to Jaeger (OTLP); `/metrics` goes to Prometheus, then
  Grafana.

## Quickstart

Requirements: Docker. Go 1.26 is only needed for development.

```sh
make up && make demo
```

`make up` starts Postgres, NATS, Jaeger, Prometheus and Grafana. `make demo` then:

1. builds the slotd image (distroless, non-root, 20 MB);
2. runs the migrations, the API and the worker as containers;
3. walks through the product, checking every claim along the way.

It exits non-zero if any check fails, and CI runs it against every change.

```
== 3. 50 clients try to hold the 10:00 slot at the same moment
   ✓ exactly 1 hold won (booking 01a2302c-5462-…); 49 got 409 slot_taken
== 4. The winner's client retries the same request with the same Idempotency-Key
   ✓ same response replayed (Idempotent-Replayed: true): no second booking, no second 409
== 6. The worker relays both events through NATS and emails the customer
   ✉  Your slot is on hold
   ✉  Your booking is confirmed
== 7. Jobs scheduled in the same transactions as the hold and the confirmation
   expire_hold | queued | 2026-12-01 06:05Z
   send_reminder | queued | 2030-01-06 09:00Z
== 8. One trace from the HTTP request to the email it caused
   ✓ 14 spans across slotd-api and slotd-worker: request → SQL → publish → process → send email
   http://localhost:16686/trace/a339e6e3…
```

| Service | URL |
|---|---|
| API | http://localhost:8080 (`/healthz`, `/readyz`; contract: [`api/openapi.yaml`](api/openapi.yaml)) |
| Jaeger | http://localhost:16686 |
| Grafana | http://localhost:3000, dashboard "slotd overview" |
| Prometheus | http://localhost:9090 |
| NATS monitor | http://localhost:8222 |

`make down` stops everything.

<details>
<summary><b>Run from source instead</b> (API and worker on the host)</summary>

```sh
make up          # dependencies only
make migrate
make api         # :8080; admin (metrics, pprof) on 127.0.0.1:6060
make worker      # another terminal; admin on 127.0.0.1:6061
```

Stop the demo containers first (`make down && make up`); they also use port 8080.

```sh
# A provider in Berlin, open Mondays 09:00-12:00 local time
PID=$(curl -s -X POST localhost:8080/v1/providers -H 'Content-Type: application/json' \
  -d '{"name":"Dr. Example","timezone":"Europe/Berlin"}' | jq -r .id)
curl -s -X PUT localhost:8080/v1/providers/$PID/availability -H 'Content-Type: application/json' \
  -d '{"rules":[{"weekday":"monday","start":"09:00","end":"12:00"}]}'

# Free one-hour slots (use --data-urlencode: "+" in offsets must be escaped)
curl -s -G localhost:8080/v1/providers/$PID/slots \
  --data-urlencode from=2030-01-07T00:00:00+01:00 \
  --data-urlencode to=2030-01-08T00:00:00+01:00 -d duration=60 | jq

# Hold 10:00 Berlin, then confirm within the 10-minute hold
BID=$(curl -s -X POST localhost:8080/v1/bookings -H 'Content-Type: application/json' \
  -H "Idempotency-Key: $(uuidgen)" \
  -d "{\"provider_id\":\"$PID\",\"customer_id\":\"$(uuidgen)\",\"start\":\"2030-01-07T09:00:00Z\",\"duration\":60}" | jq -r .id)
curl -s -X POST localhost:8080/v1/bookings/$BID/confirm -H "Idempotency-Key: $(uuidgen)" | jq .status
```

Configuration is environment variables only, validated at startup (see
[`.env.example`](.env.example)).
</details>

## Hard problems and how each is solved

| Problem | Solution | Proof | Decision |
|---|---|---|---|
| **Double booking** under concurrency, including partly overlapping ranges | A Postgres exclusion constraint (`EXCLUDE USING gist (provider_id WITH =, during WITH &&)`) on active bookings. Holds insert with `ON CONFLICT DO NOTHING`, because a plain `INSERT` deadlocks under contention | 1000 goroutines on one slot: exactly 1 winner, 20 runs under `-race` (`make stress`). Over HTTP: 500 virtual users, one winner per slot in every run | [ADR-002](docs/adr/002-preventing-double-booking.md), with benchmarks of 4 strategies |
| **Races on transitions** (confirm vs confirm, confirm vs cancel) | A single conditional `UPDATE … WHERE status = 'held' AND hold_expires_at > now()`, with no read-then-write | 100 concurrent confirms: exactly one succeeds. Confirm racing cancel never ends in an illegal state | |
| **Client retries** | `Idempotency-Key`: the response is stored per key and replayed. Key reused with a different body → 422; still in progress → 409; a 5xx releases the key; a crashed owner's key is taken over after a lease | Middleware and Postgres store tests; demo step 4 | [API](#api) |
| **Database and broker consistency** (dual write) | Transactional outbox: the event row commits with the change. A relay publishes it with `Nats-Msg-Id` for broker dedup. Consumers deduplicate through an inbox table, retry with backoff and dead-letter | The relay is killed mid-batch → after restart, all 10 events are in the stream exactly once, in order. The same event delivered twice → one email | [ADR-003](docs/adr/003-transactional-outbox.md) |
| **Work that must happen later**, surviving crashes | A Postgres `jobs` table enqueued in the cause's transaction. Workers claim with `FOR UPDATE SKIP LOCKED` under a lease; a reaper requeues the jobs of dead workers. Retries use backoff with jitter, then `dead`. Handlers are idempotent conditional UPDATEs | 3 worker processes, one killed with SIGKILL mid-run → all 300 jobs complete, each effect applied once. `goleak` finds no goroutine leaks | [ADR-004](docs/adr/004-postgres-job-queue.md), with throughput numbers |
| **Time zones and DST** | Rules are wall-clock times in the provider's IANA zone. Skipped and repeated hours are resolved explicitly, not left to `time.Date` | Table-driven tests on Europe/Berlin spring-forward and fall-back | |
| **Seeing across async boundaries** | The trace context is stored with the outbox row, carried in a NATS header and continued by the consumer. SQL spans are named after their sqlc query, and logs carry `trace_id` | A test checks the parent chain from request to email. When the propagation was broken on purpose, it failed | [docs/performance.md](docs/performance.md) |

## Results

Measured with k6 against the real stack on one laptop (Apple M2; dependencies in Docker;
k6 on the same machine). Each figure is the median of 3 runs from a fresh database. The
method, ranges, CPU profile and findings are in [docs/performance.md](docs/performance.md).

| Scenario | DB pool | req/s | p50 | p95 | p99 | Errors |
|---|---|---|---|---|---|---|
| Slot listing (read-heavy), 50 VUs | 8 (default) | 2,346 | 19 ms | 33 ms | 57 ms | 0 |
| Slot listing (read-heavy), 50 VUs | 32 | 3,351 | 13 ms | 26 ms | 43 ms | 0 |
| Hot slot: 500 VUs fight for one slot | 8 (default) | 1,122 | 426 ms | 591 ms | 693 ms | 0 |
| Hot slot: 500 VUs fight for one slot | 32 | 1,712 | 270 ms | 410 ms | 465 ms | 0 |

- **Hot slot:** every run ended with exactly **one winner per slot**. Every loser got
  `409 slot_taken`; there were no 5xx errors or timeouts.
- **Pool size:** the pool metrics showed requests queuing for one of the 8 default
  connections. With 32, throughput rises by 53% and p99 drops by a third; beyond that,
  Postgres becomes the limit.

| Go benchmark (`availability.Slots`, 31 days of 30-minute slots) | before | after | |
|---|---|---|---|
| 50 bookings | 125 µs | 20 µs | −84% |
| 450 bookings | 634 µs | 20 µs | −97% |

What changed: slot × booking overlap tests were replaced by a single sorted sweep. A
randomized test checks it against the old code. benchstat output and the trade-off are in
[docs/performance.md](docs/performance.md#go-benchmark-slot-computation).

| Other measurements | |
|---|---|
| Outbox: commit to publish | 2–14 ms (woken by `LISTEN/NOTIFY`, not polling) |
| Job queue throughput (no-op jobs) | ~730 jobs/s at 1 goroutine, ~3,600 at 8, ~7,000–8,500 at 32 |
| Coverage of `internal/` (unit + integration) | 84% |
| Production image | 20 MB, distroless, runs as non-root |

**One trace from request to email:**

![Jaeger trace: POST /v1/bookings → SQL → publish → process → send email](docs/images/trace-request-to-email.png)

<details>
<summary><b>Grafana dashboard</b> during the load tests</summary>

![Grafana: HTTP rate and latency, booking outcomes, outbox lag](docs/images/grafana-overview.png)
</details>

## Non-goals

These are deliberately out of scope. Each would be real work, and none would show anything
new about the problems above.

- **Authentication and authorization.** Any client may act for any customer or provider.
- **Payments.** A "hold" stands in for the reserve-then-pay window; nothing is charged.
- **Real email delivery.** The notifier logs a mock email. A real provider would get the
  event id as its idempotency key.
- **Multi-region or active-active.** One Postgres primary is the source of truth.
- **Product features:** a UI, recurring bookings, calendar sync, multi-tenancy, multiple
  resources per booking.

## What changes at 100× scale

Today one laptop serves about 3,400 reads/s and 1,700 contended writes/s. At 100× that
load, these change, roughly in this order:

- **Reads: fewer round trips, then replicas.**
  - A CPU profile shows slot listing is bound by its three queries; the computation itself
    is under 1% of CPU.
  - Cache providers and rules, which rarely change (invalidate on `PUT`).
  - Serve busy intervals from read replicas. Slightly stale slot lists are fine, because
    the hold itself is the authority.
- **Backpressure instead of queues.**
  - Under contention, requests queued for a connection for 400+ ms.
  - Bound the in-flight work per instance and reject early with `429` and `Retry-After`
    once the wait for a connection exceeds a latency budget.
  - For flash-sale providers, serialize holds per provider so they don't take connections
    from everyone else.
- **Partition and shard bookings by provider.**
  - A booking never spans providers, so `provider_id` is the natural shard key.
  - Hash-partition `bookings` on it. Exclusion constraints on partitioned tables need
    Postgres 17+, with the partition key compared by equality, which this constraint already
    does.
  - Then spread partitions across clusters behind a routing layer.
- **Give the scheduler its own store.**
  - Each job is an insert plus two updates on the booking primary, which adds WAL and vacuum
    work competing with bookings.
  - Move `jobs` to a separate database, and enqueue through the outbox to keep atomicity.
  - Or use a broker with scheduled delivery once the transaction coupling can go.
  - Time-partition what stays, and drop old partitions instead of `DELETE`.
- **Outbox and idempotency tables:**
  - shard relays by aggregate hash, which keeps per-booking order;
  - partition the outbox and idempotency keys by day and drop partitions;
  - consider change data capture (logical decoding) instead of polling.
- **Broker and telemetry:**
  - replicated JetStream streams (R3) and partitioned consumer subjects;
  - tail-based sampling in an OTel Collector, which keeps errors and slow traces instead of
    1% at random.

## API

Contract: [`api/openapi.yaml`](api/openapi.yaml). Types and routing are generated from it
with oapi-codegen.

| Method | Path | Purpose |
|---|---|---|
| POST | `/v1/providers` | create provider |
| PUT | `/v1/providers/{id}/availability` | replace weekly rules |
| GET | `/v1/providers/{id}/slots?from=&to=&duration=` | list free slots |
| POST | `/v1/bookings` | hold a time range (`Idempotency-Key` required) |
| POST | `/v1/bookings/{id}/confirm` | confirm a hold (`Idempotency-Key` required) |
| POST | `/v1/bookings/{id}/cancel` | cancel (key optional) |
| GET | `/v1/bookings/{id}` | read booking |

Errors are RFC 9457 `application/problem+json` with a stable `code` (`invalid_input`,
`not_found`, `slot_taken`, `hold_expired`, `invalid_transition`, …) and the request ID.

| Idempotency-Key situation | Response |
|---|---|
| New key | execute, store the response |
| Same key, same request, completed | replay the stored response, `Idempotent-Replayed: true` |
| Same key, same request, still running | `409 idempotency_in_progress` |
| Same key, different request | `422 idempotency_key_reused` |
| First attempt returned 5xx | key released, a retry executes again |

"Same request" compares method, path and the JSON body in canonical form, so key order and
whitespace don't matter. Keys are kept for 24 hours.

## Development

```sh
make lint           # golangci-lint
make test           # unit tests, race detector
make test-int       # + integration tests against real Postgres and NATS (testcontainers; needs Docker)
make cover          # integration run with coverage of internal/
make stress         # the 1000-goroutine proof, 20 runs, -race
make bench          # Go benchmarks (slot computation); compare runs with benchstat
make bench-locking  # ADR-002: double-booking strategies against real Postgres
make bench-jobs     # ADR-004: job queue throughput
make load           # k6: read-heavy slot listing + 500-VU hot slot (needs make api, k6)
make image          # build the production image
make gen            # regenerate sqlc + OpenAPI code after editing queries/ or api/openapi.yaml
make vuln           # govulncheck
```

CI runs on every push and pull request:

- lint;
- unit tests under `-race`;
- integration tests with coverage;
- `govulncheck`;
- an image build that runs the full demo against the built image.

```
cmd/api/                  HTTP server binary
cmd/worker/               outbox relay, notifier, job scheduler
cmd/migrate/              applies the embedded migrations (one-off step before api/worker)
internal/availability/    pure slot computation (no DB)
internal/booking/         domain, service, Postgres store, booking jobs
internal/httpapi/         HTTP handlers, error mapping (generated server in api.gen.go)
internal/idempotency/     Idempotency-Key middleware + Postgres store
internal/events/          event envelope and payloads (shared by producer and consumers)
internal/outbox/          writer (same-transaction enqueue) + relay to JetStream
internal/notify/          notification consumer: inbox dedup, retry, DLQ
internal/scheduler/       delayed-job queue: claim, worker pool, retries, reaper, periodic jobs
internal/platform/        config, logging, db (+ sqlc), httpx, natsx, telemetry
migrations/  queries/     goose migrations (embedded) and sqlc queries
deploy/                   Prometheus config, Grafana provisioning and dashboard
loadtest/                 k6 scenarios
scripts/demo.sh           the scripted end-to-end demo
docs/adr/                 architecture decision records
```

## Architecture decisions

- [ADR-001: Modular monolith with two binaries](docs/adr/001-modular-monolith-two-binaries.md)
- [ADR-002: Preventing double booking](docs/adr/002-preventing-double-booking.md)
- [ADR-003: Transactional outbox for domain events](docs/adr/003-transactional-outbox.md)
- [ADR-004: Postgres-backed delayed-job queue](docs/adr/004-postgres-job-queue.md)
