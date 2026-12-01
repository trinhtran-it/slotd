# Performance

Measured numbers for slotd under load, how they were taken, and what they show.
All results on this page are real runs; none are estimates.

## Environment

| | |
|---|---|
| Machine | Apple M2 laptop (8 cores, 16 GB), fanless |
| Dependencies | Postgres 16, NATS 2.15, Jaeger, Prometheus in Docker Desktop (VM: 8 vCPU, 8 GB) |
| slotd | `api` and `worker` binaries on the host, built with Go 1.26 |
| Load generator | k6 v0.57 on the **same machine**, competing for the same CPU |
| Telemetry on | JSON access logs (info); traces sampled at 1% (`OTEL_TRACES_SAMPLER=parentbased_traceidratio`, arg `0.01`); Prometheus scraping every 5 s |

Everything shares one laptop, so treat absolute numbers as an order of magnitude. The
comparisons between configurations are what carry over to other hardware.

## Protocol

For each configuration, three times:

1. `docker compose down -v && up`: start from a fresh database, then migrate and start
   `api` and `worker`.
2. Wait 30 s, run scenario (a) for 60 s, cool down for 60 s, run scenario (b) for 30 s.
3. Check in SQL that every hot slot has exactly one active booking.

Each table cell is the **median of the three runs**, taken per statistic. The ranges show
the spread.

## Scenarios ([`loadtest/`](../loadtest))

- **(a) Read-heavy slot listing** ([`slots.js`](../loadtest/slots.js)): 50 virtual users
  with no think time list a week of 30-minute slots, starting on a random day.
  - The provider is in Europe/Berlin, open weekdays 08:00–12:00 and 13:00–20:00.
  - It has 200 confirmed bookings spread over four weeks.
  - Each request costs three queries (provider, rules, busy intervals) plus the slot
    computation.
- **(b) Hot slot** ([`hot_slot.js`](../loadtest/hot_slot.js)): 500 virtual users race to
  hold the same slot.
  - Every second a new round starts with a fresh slot.
  - Exactly one hold per round may get `201`; every other attempt must get `409 slot_taken`.
  - Any other response (5xx, timeout, deadlock) fails the run.
  - Each attempt is a full write path: claim the idempotency key, read provider and
    rules, then one transaction (expire lapsed holds, insert the hold, outbox event,
    expiry job), then store the response.

## Results

| Scenario | DB pool | req/s | p50 | p95 | p99 | Errors |
|---|---|---|---|---|---|---|
| (a) slot listing, 50 VUs | 8 (default) | **2,346** (1,902–2,376) | 19.1 ms | 33.2 ms | 56.8 ms (47.5–64.9) | 0 |
| (a) slot listing, 50 VUs | 32 | **3,351** (2,698–3,806) | 13.1 ms | 25.8 ms | 42.6 ms (33.7–61.7) | 0 |
| (b) hot slot, 500 VUs | 8 (default) | **1,122** (702–1,182) | 426 ms | 591 ms | 693 ms (641–1,656) | 0 |
| (b) hot slot, 500 VUs | 32 | **1,712** (1,664–1,791) | 270 ms | 410 ms | 465 ms (426–510) | 0 |

**Correctness under load:** all six hot-slot runs ended with exactly one active booking per
slot (30–31 slots per run). Every losing attempt got `409 slot_taken`; none failed. That is
the same guarantee `make stress` proves in-process, now through HTTP, the idempotency
layer, the outbox and a live worker.

## Findings

### 1. Under write contention, the connection pool is the bottleneck

During the hot-slot run with the default pool, the dashboard's pool metrics showed:

- all 8 of 8 connections checked out the whole time;
- `rate(slotd_db_pool_acquire_wait_seconds_total)` at about **490 s/s**, meaning on
  average about 490 requests were waiting for a connection.

Little's law agrees: 500 users ÷ 1,122 req/s ≈ 0.45 s, which is the measured p50. Requests
spend most of their time queuing for the pool, not in Postgres.

| Pool | Hot slot req/s | p99 | |
|---|---|---|---|
| 8 | 1,122 | 693 ms | default: `max(4, cores)` |
| 32 | 1,712 (+53%) | 465 ms (−33%) | |
| 64 (single run) | 1,907 (+11% on 32) | 503 ms (worse than 32) | Postgres is now the limit |

On this machine the gains flatten at about 32 connections. Reads gain too: +43% req/s and
−25% p99 at 32. The pool size is set through `DATABASE_URL`
(`…&pool_max_conns=32`). The code default stays at pgx's `max(4, cores)`, because the right
size depends on the database host's cores and on other clients, not on the API's machine.

> **A trap to note.** A first pool-32 read run, taken right after the hot-slot run on the
> same database, came out *slower* than pool 8 (1,702 vs 2,004 req/s). It looked like
> "bigger pools hurt reads". Re-measuring from a fresh database, with cool-downs and three
> runs each, showed the opposite. The bias came from the warm machine and a database grown
> by about 100k rows. Hence the protocol above.

### 2. The API is bound by database round trips, not by CPU

I took a 20 s CPU profile from the admin port during scenario (a)
(`go tool pprof http://127.0.0.1:6060/debug/pprof/profile?seconds=20`):

| | share of CPU samples |
|---|---|
| network syscalls (Postgres and HTTP I/O) | 57% |
| `httpapi.ListSlots`, cumulative | 45%, mostly inside its three `pgx` queries |
| `availability.Slots` (the slot computation) | **0.9%** |

The next win is fewer round trips per request rather than faster Go code: fold provider,
rules and busy intervals into one query, or cache provider and rules, which change rarely.

### 3. Run-to-run variance is large on a laptop

Hot slot with pool 8 ranged from 702 to 1,182 req/s across three runs of the same
configuration. Unchanged code in the Go benchmarks below (`Windows`) drifted 5% between
runs. Medians of repeated runs, and comparisons made under the same protocol, are the only
numbers worth quoting.

## Go benchmark: slot computation

`availability.Slots` cuts availability windows into slots and drops those overlapping a
booking. It used to test **every slot against every booking**, which is O(slots × bookings).

The new version:

1. merges the bookings once into a sorted, disjoint list;
2. for each window, binary-searches the first booking that can matter;
3. walks forward in step with the slots.

That is O(b log b + w log b + s). Correctness is pinned by `TestSlots_MatchesNaive`: on
2,000 random inputs it compares the new version with the old one, kept as an oracle. The
inputs include unsorted and overlapping bookings and overlapping windows.

`go test -bench . -count 10 ./internal/availability/` on a month of 30-minute slots
(about 460 slots) for a busy provider:

```
                   │   naive.txt   │              sweep.txt               │
                   │    sec/op     │    sec/op     vs base                │
Slots/booked=0-8      13.24µ ±  5%   14.65µ ± 10%  +10.67% (p=0.005 n=10)
Slots/booked=50-8    125.02µ ± 12%   20.49µ ±  4%  -83.61% (p=0.000 n=10)
Slots/booked=250-8   449.77µ ±  5%   23.51µ ±  6%  -94.77% (p=0.000 n=10)
Slots/booked=450-8   634.03µ ±  3%   19.77µ ±  7%  -96.88% (p=0.000 n=10)
Windows-8             12.70µ ±  6%   13.30µ ±  4%   +4.68% (p=0.029 n=10)   (unchanged code: noise level)

                   │  naive.txt   │                 sweep.txt                 │
                   │     B/op     │     B/op       vs base                    │
Slots/booked=50-8    63.33Ki ± 0%    73.28Ki ± 0%    +15.72% (p=0.000 n=10)
Slots/booked=250-8   31.33Ki ± 0%    74.66Ki ± 0%   +138.30% (p=0.000 n=10)
Slots/booked=450-8   1.578Ki ± 0%   30.156Ki ± 0%  +1810.89% (p=0.000 n=10)
```

- **Win:** up to 32× faster (634 µs → 20 µs at 450 bookings). The cost is now flat in the
  number of bookings instead of growing with it.
- **Price:** about 30 KB more allocation per call, for the merged copy of the bookings.
  The bookings come from the database already sorted, so a follow-up could skip the copy
  when the input is sorted.
- **No bookings:** +10% (14 µs). That is within the noise shown by the unchanged `Windows`
  row.
- **End-to-end effect:** small for the load-test provider (about 50 bookings per weekly
  query), as the profile above shows. It matters for busy providers asking for the full
  31-day range, where the old code spent 0.6 ms of CPU per request.

## Reproduce

```sh
make up migrate
make api        # terminal 1 (optionally DATABASE_URL=…&pool_max_conns=32)
make worker     # terminal 2
make load       # k6: scenario (a), then (b)
make bench      # Go benchmarks; compare runs with benchstat
```
