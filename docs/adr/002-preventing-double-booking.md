# ADR-002: Preventing double booking

- **Status:** Accepted
- **Date:** 2026-11-28

## Context

The core invariant: **no two active bookings (held or confirmed) of one provider may
overlap in time.** It must hold under any concurrency: many clients racing for the same
slot, and also for *different but overlapping* ranges (10:00–11:00 vs 10:30–11:30), which
a unique index cannot express.

Requirements:

1. Correct under concurrency, verified by tests, not argued.
2. Holds for unrelated slots of the same provider should not wait for each other. A busy
   provider gets many requests for different times.
3. Losers learn quickly and precisely (`409 slot_taken`).
4. Simple enough that a future change can't quietly break it.

## Options

| | How it works | Serializes |
|---|---|---|
| **A. Exclusion constraint** | `EXCLUDE USING gist (provider_id WITH =, during WITH &&) WHERE status IN ('held','confirmed')`; the database rejects an overlapping insert | only *conflicting* inserts |
| **B. `SELECT … FOR UPDATE`** | lock the provider row, check for overlap, insert, commit | every hold of the provider |
| **C. Advisory lock** | `pg_advisory_xact_lock(hash(provider_id))`, check, insert, commit | every hold of the provider |
| **D. Optimistic versioning** | read `provider.version`, check, insert, `UPDATE … SET version = version+1 WHERE version = $read`; 0 rows → roll back and retry | nothing up front; conflicts retry |

B, C and D are "check-then-insert" schemes. They're correct only if every code path that
writes bookings takes the same lock or bumps the same version. A, by contrast, is
enforced by the database for every writer, including ad-hoc SQL and future code.

(`SELECT … FOR UPDATE` on the *bookings* rows doesn't work: you can't lock rows that
don't exist yet. That's why B locks the parent provider row.)

## Measurements

All four were implemented minimally on separate tables and benchmarked against real
Postgres ([`locking_bench_test.go`](../../internal/booking/locking_bench_test.go)). Before
being measured, each one must pass a correctness test: 200 concurrent same-slot holds give
exactly one winner, and 200 overlapping holds persist zero overlaps. A fast but wrong
strategy isn't a result.

**Setup:** Apple M2 (8 cores), Postgres 16 in Docker (8 CPU, 8 GB) via testcontainers,
pgxpool with 32 connections. Median of 5 runs × 2s each; the range across runs is in
brackets. Reproduce with `make bench-locking`.

| Strategy | Uncontended latency (1 worker) | Hot provider (32 workers, distinct slots) | Hot slot (32 workers, same slot) |
|---|---|---|---|
| A. Exclusion, `ON CONFLICT DO NOTHING` | **0.41 ms** [0.36–0.43] | **81 µs/op ≈ 12,300 holds/s** [80–85] | **45 µs/op ≈ 22,000 rejections/s** [42–47] |
| A′. Exclusion, plain `INSERT` | 0.35 ms [0.35–0.41] | 68 µs/op ≈ 14,700 holds/s [60–81] | *not measurable, see below* |
| B. `SELECT … FOR UPDATE` | 1.64 ms [1.53–1.70] | 1.10 ms/op ≈ 910 holds/s [1.02–1.30] | 717 µs/op [714–747] |
| C. Advisory lock | 1.69 ms [1.58–1.79] | 1.09 ms/op ≈ 920 holds/s [1.01–1.11] | 737 µs/op [709–785] |
| D. Optimistic version | 1.89 ms [1.81–2.00] | 5.60 ms/op ≈ 180 holds/s [5.24–6.15], **11.2 retries/op** | 145 µs/op [139–164] |

The parallel columns report wall time divided by completed operations, i.e. inverse
throughput.

Reading the numbers:

- **Uncontended: about 4× faster.** A is one statement, one round trip. B, C and D need a
  transaction with 4–6 round trips (`BEGIN`, lock or read, check, insert, [bump], `COMMIT`).
- **Hot provider: about 13× the throughput of B/C, and 68× that of D.** This is the
  requirement-2 scenario. B and C serialize *every* hold of the provider, even ones that
  could never conflict, so 32 workers behave like about one. A only makes conflicting
  inserts wait, so non-overlapping holds run in parallel. D is worst: every concurrent
  commit invalidates everyone else's read, so each hold retries about 11 times.
- **Hot slot:** after the first winner commits, A rejects in a single statement. D does
  well here too (the check sees the winner, and nothing is bumped). B and C still queue
  every loser behind the lock.

### Plain `INSERT` deadlocks under contention

Variant A′ (plain `INSERT`, treat `23P01` as taken) is fastest when nothing conflicts, but
racing **conflicting** inserts can deadlock. Each transaction inserts its index entry,
then waits on the other's uncommitted row (`40P01 deadlock detected`). Postgres detects
each deadlock only after `deadlock_timeout` (1s), and retried victims deadlock again.

With 200 racing, partially overlapping holds, each run capped at 45s
(`PROBE_DEADLOCKS=1 go test -tags=integration -run TestDeadlockProbe -v ./internal/booking/`):

| Variant | Runs finished | Deadlocks per run | Time |
|---|---|---|---|
| A′ plain `INSERT` + retry on `40P01` | **0 of 5** (169–194 of 200 holds done at the cap) | 54–131 | > 45 s |
| A `INSERT … ON CONFLICT ON CONSTRAINT … DO NOTHING` | 5 of 5 | **0** | 23–32 ms |

The same storm sometimes appeared with 200 *identical* ranges, and it hung the first
version of this project's 1000-goroutine stress test. `INSERT … ON CONFLICT DO NOTHING`
uses speculative insertion. It checks for conflicts before inserting, and when a race is
detected it backs out its own tuple instead of waiting while holding it. Postgres supports
exclusion constraints as arbiters for `DO NOTHING`. Its cost is about 19% over a plain
insert when nothing conflicts (81 vs 68 µs/op), and in exchange it doesn't deadlock under
contention.

## Decision

**Exclusion constraint, written with `INSERT … ON CONFLICT ON CONSTRAINT bookings_no_overlap DO NOTHING`.**
No returned row means `ErrSlotTaken` (409). `23P01` is still mapped as a fallback for any
other writer.

State transitions use the same principle: a **conditional `UPDATE`** whose `WHERE` clause
is the guard (`WHERE id = $1 AND status = 'held' AND hold_expires_at > now()`). Two
concurrent confirms can't both pass a check and both write. The row is read only after
zero rows matched, and only to explain why (`hold_expired`, `invalid_transition`,
`not_found`).

## Consequences

- **Positive:** the invariant is enforced by the database for every writer; no lock
  discipline to remember. It's the fastest correct option in every scenario measured.
  The service has no retry loops.
- **Constraint can't see time:** an exclusion constraint can't reference `now()`, so a
  lapsed hold (`status = 'held'`, `hold_expires_at` in the past) still occupies its range.
  Mitigation:
  - a new hold first marks overlapping lapsed holds `expired` in the same transaction;
  - slot listing ignores lapsed holds;
  - the scheduler (Phase 4) expires the rest and emits `booking.expired` events.
- **Cost:** `btree_gist` extension, a GiST index maintained on every write, and Postgres
  lock-in for this invariant. All are acceptable for a Postgres-centred design (ADR-001).
- **Not a substitute for idempotency:** a retried request is a new insert as far as the
  constraint is concerned. Client retries are handled by `Idempotency-Key`; see the README.
- **When to revisit:** if one provider's write rate ever exceeds a single Postgres
  primary, the next steps are partitioning bookings by provider (the constraint is
  per provider, so it partitions cleanly), then per-provider sharding. Not before.

## Caveats on the numbers

These numbers come from a laptop with Docker networking. Absolute values aren't
production figures; the **ratios** are the point, and they come from round-trip counts
and lock scope, which don't change with hardware. benchstat needs 6+ samples for
confidence intervals, so the table reports median and range across 5 runs instead.
