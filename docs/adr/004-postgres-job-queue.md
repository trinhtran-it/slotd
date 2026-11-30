# ADR-004: Postgres-backed delayed-job queue

- **Status:** Accepted
- **Date:** 2026-11-30

## Context

slotd needs work done **later**, at a specific time:

| Job | When | Created by |
|---|---|---|
| `expire_hold` | at the hold's `hold_expires_at` (10 min after the hold) | the hold transaction |
| `send_reminder` | 24 h before a confirmed booking starts (days or months ahead) | the confirm transaction |
| `purge_*` housekeeping | hourly | the scheduler itself |

Requirements:

1. **A job exists if and only if its cause committed.** A hold whose expiry job was
   lost would expire late, and `booking.expired` would fire late or never. An expiry job
   for a hold that rolled back would act on nothing. This is ADR-003's dual-write problem
   again.
2. **Survives crashes:** a worker killed mid-job must not lose the job.
3. **Delays from seconds to months**, at a precise time.
4. **Retries with backoff, then a dead state** that someone can inspect, rather than an
   endless loop or a silent drop.
5. Low volume: at most two jobs per booking, plus housekeeping.

## Options

| | Atomic with the booking change | Long delays | Inspect and repair | New infrastructure |
|---|---|---|---|---|
| **A. Postgres `jobs` table + `SKIP LOCKED`** | yes: same transaction | yes: `run_at` column | SQL | none |
| **B. Redis sorted set** (score = run time, e.g. asynq) | no: enqueue after commit, or add an outbox | yes | tool-specific; Redis memory holds every pending job | Redis, with AOF persistence to be durable |
| **C. NATS JetStream scheduling** (`WithScheduleAt`, or publish then `NakWithDelay`) | no: still has to go through the outbox | `@at` scheduling yes; `NakWithDelay` is a retry delay, not a timer for months | stream inspection; no "dead jobs where kind = …" query | none (already running NATS), but scheduling has to be enabled per stream |

B and C both move the job's state into a second system. That brings back the
transaction gap that ADR-003 closed. We could close it again by routing jobs through the
outbox, but then a job needs two hops (outbox → broker → worker) to do what one table does.

## Decision

**A: a `jobs` table in Postgres, run by the worker binary.**

- **Enqueue:** `scheduler.Enqueue(ctx, q, …)` takes the caller's `*sqlc.Queries`, so the
  hold transaction inserts its `expire_hold` job and the confirm transaction its
  `send_reminder`. An optional `dedup_key` (unique) makes enqueueing idempotent.
- **Claim:** one statement moves up to N due jobs to `running` under a lease:
  - candidates are picked with `FOR UPDATE SKIP LOCKED`, so concurrent workers never wait
    on, or double-claim, the same row;
  - each job gets `locked_by` = worker id, `locked_until` = now + lease, `attempts + 1`;
  - the candidates come from a `MATERIALIZED` CTE rather than `WHERE id IN (SELECT …
    LIMIT n)`. If the planner re-scanned such a subquery, SKIP LOCKED could return
    different rows on the second scan and claim more than N.
- **Only known kinds:** a worker claims only kinds it has handlers for, so during a
  rolling deploy an old worker leaves a new job kind for the new workers instead of
  failing it.
- **Worker pool:** one fetcher hands jobs to N goroutines under an `errgroup`.
  - It claims only as many jobs as there are idle goroutines, so a claimed job starts at
    once instead of waiting while its lease runs.
  - Each job runs under `context.WithTimeout`, inside `recover()`.
- **Outcomes:** each is one conditional `UPDATE … WHERE id = $1 AND locked_by = $me`:
  - success → `succeeded`;
  - failure → `queued` again at `now() + backoff`. The backoff is exponential with equal
    jitter (1 s doubling, capped at 10 min), so jobs that failed together don't retry in
    lockstep;
  - `max_attempts` reached (default 10), or a `Permanent` error → `dead`.
- **Reaper:** every 15 s, any worker requeues `running` jobs whose `locked_until` has
  passed (their worker died). A requeue counts as an attempt, so a job that crashes its
  worker every time ends up `dead` instead of looping.
- **Stale workers can't overwrite:** if a slow worker's lease lapsed and the job was
  reaped and claimed elsewhere, the slow worker's outcome `UPDATE` matches 0 rows.
- **Graceful stop:** on SIGTERM the fetcher stops claiming, and in-flight jobs get
  `SHUTDOWN_TIMEOUT` to finish. Jobs still running then are cancelled and **released**
  (back to `queued`, attempt not charged): the job didn't fail, the worker went away.
- **Periodic jobs:** every worker tries to enqueue each periodic kind several times per
  window, with `dedup_key = kind@<window start>`. The unique index lets exactly one insert
  per window win, so there's no leader election and no missed window when a worker dies.
- **Idempotent handlers:** delivery is at-least-once. The booking handlers are
  conditional UPDATEs plus an outbox event in one transaction:
  - `expire_hold`: `WHERE status = 'held' AND hold_expires_at <= now()`;
  - `send_reminder`: `WHERE status = 'confirmed' AND reminder_sent_at IS NULL AND
    lower(during) > now()`.

  A second run matches no row and emits nothing. Jobs carry only the booking id and
  re-read the current state, so a cancelled booking simply gets no reminder; nothing has
  to delete the job.

### What happens when things fail

| Failure | Outcome | Verified by |
|---|---|---|
| Hold transaction rolls back | no booking, no expiry job | same transaction; `TestJobs_HoldSchedulesExpiry` checks the job is written with the hold |
| Worker `SIGKILL`ed holding jobs | lease lapses; reaper requeues; survivors run them; every job succeeds, each effect applied once | `TestScheduler_WorkerKilledMidRun_EveryJobCompletes`: 3 workers, 300 jobs, the victim is a real separate process killed with SIGKILL |
| Worker down while jobs come due | they wait; run on restart | manual run: worker `kill -9`'d, hold lapsed meanwhile, `expire_hold` ran on restart and the customer got "Your hold expired" |
| Handler returns an error | retried with backoff, `last_error` kept | `TestScheduler_RetriesWithBackoffThenSucceeds` |
| Error persists | `dead` after `max_attempts` | `TestScheduler_DeadAfterMaxAttempts` |
| Payload can't decode / `Permanent` error | `dead` at once, no retries | `TestScheduler_PermanentErrorIsDeadAtOnce`, `TestJSON_UndecodablePayloadIsPermanent` |
| Handler panics | recovered, counted as a failure; the goroutine keeps working | `TestScheduler_PanicIsRecovered` |
| Handler hangs | job context deadline | `TestScheduler_JobTimeout` |
| Job crashes its worker on every attempt | reaper counts attempts → `dead` | `TestReap_RequeuesLapsedLeases` |
| Slow worker finishes after losing its lease | its outcome is ignored | `TestComplete_StaleWorkerCannotOverwrite` |
| SIGTERM with jobs in flight | stops claiming, finishes them | `TestScheduler_GracefulStop_DrainsInFlight` |
| Job outlives the drain deadline | cancelled, released, attempt not charged | `TestScheduler_GracefulStop_DeadlineReleasesJob` |
| Several workers schedule the same periodic job | one run per window | `TestPeriodic_OneRunPerWindowAcrossSchedulers` |
| Goroutines left behind on shutdown | test package fails | `goleak` in `TestMain`. Verified by leaking the reaper on purpose: the package failed |

## Consequences

- **Positive:** jobs are as durable and as transactional as the bookings that cause
  them. There's no new infrastructure, and the queue is plain SQL to inspect and repair:
  `SELECT kind, last_error FROM jobs WHERE status = 'dead'`, then
  `UPDATE … SET status = 'queued'` to retry.
- **Throughput is enough by a wide margin:** `make bench-jobs` (no-op jobs, Postgres in
  Docker on a laptop, pool of 8 connections):

  | Concurrency | jobs/s |
  |---|---|
  | 1 | ~730 |
  | 8 | ~3,600 |
  | 32 | ~7,000–8,500 |

  slotd creates at most two jobs per booking. The ceiling is the database's write rate,
  and at concurrency 32 the 8-connection pool is the bottleneck.
- **Polling:** an idle worker runs one cheap indexed query per second, on
  `(status, run_at)`. A job can therefore start up to 1 s after it is due. That is fine
  for expiry and reminders. A NOTIFY wake-up, as the relay has, would only help jobs due
  *now*.
- **Write amplification and vacuum:** each job is an insert plus two updates (claim and
  outcome), which leaves dead tuples behind for autovacuum. Finished jobs are purged
  hourly: succeeded after 7 days, dead after 30.
- **Long transactions hurt:** a transaction left open elsewhere stops vacuum from
  cleaning the table, so a busy queue table bloats. Monitoring this belongs to Phase 5.
- **When to revisit:** if job volume grows to tens of thousands per second, or jobs
  stop being tied to database transactions, a dedicated broker becomes the better fit.
  Handlers wouldn't change; only `Enqueue` and the fetcher would.
- **Upgrade note:** holds created before this migration have no expiry job. They still
  stop blocking via lazy expiry, and with a 10-minute TTL the gap closes by itself
  10 minutes after deploy.
