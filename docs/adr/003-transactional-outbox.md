# ADR-003: Transactional outbox for domain events

- **Status:** Accepted
- **Date:** 2026-11-30

## Context

Every booking change (held, confirmed, cancelled, expired) must produce an event on
NATS JetStream, so that notifications and future consumers can react. That means two
writes to two systems that share no transaction: the booking row in Postgres, and the
message in NATS. This is the **dual-write problem**:

| Approach | Failure | Result |
|---|---|---|
| Commit, then publish | crash or broker outage after commit | booking changed, **event lost**, forever |
| Publish, then commit | commit fails (constraint, deadlock, crash) | **event for a change that never happened** |
| Publish inside the transaction | broker slow or down | every booking request stalls or fails on a dependency it doesn't need; the commit can still fail after publishing |

Retries don't fix the first row: the process that would retry is the one that crashed.
A two-phase commit (XA) across Postgres and NATS isn't available, and would couple the
API's availability to the broker's anyway.

## Options

1. **Publish after commit** (with retries in-process). Simple, but loses events on crash,
   as above.
2. **Change data capture** (logical decoding / Debezium reading the WAL). No extra writes
   in application code, but adds a heavyweight component (Kafka Connect or similar),
   replication slots to operate, and events shaped like table rows rather than domain
   events.
3. **Transactional outbox.** Write the event into an `outbox` table **in the same
   transaction** as the change; a separate relay publishes committed rows and marks them
   published.
4. **Listen to yourself.** Publish first and update the database from your own consumer.
   This makes the API eventually consistent for its own writes, which doesn't work for
   holds, where the caller needs an immediate yes or no.

## Decision

**Transactional outbox (3), relayed by the worker binary.**

- `outbox(id bigserial, topic, aggregate_id, payload jsonb, headers jsonb, created_at,
  published_at)` with a partial index `WHERE published_at IS NULL`, so the relay's scan
  stays small however large the table grows.
- The booking store writes each event via `outbox.Enqueue` inside the same `db.WithTx`
  as the state change. A rejected change (slot taken, invalid transition) rolls back and
  writes no event.
- Event envelope `{id, type, version, occurred_at, data}`, published on subject
  `<type>.v<version>` (`booking.held.v1`, …). `data` carries the booking's state after
  the change. Within a version, fields may only be added.
- **Relay:** each batch is one transaction:
  1. `SELECT … FOR UPDATE SKIP LOCKED LIMIT 100`;
  2. publish each row in id order, waiting for JetStream's ack;
  3. `UPDATE … SET published_at = now()` for the rows published, then commit.

  It wakes on Postgres `NOTIFY` (sent at commit by an `AFTER INSERT` trigger), with a 1s
  poll as fallback.
- **Duplicates are expected and absorbed twice:**
  - the broker drops repeats within a 2-minute window, because `Nats-Msg-Id` is set to
    the outbox id;
  - consumers record each event id in an `inbox` table in the same transaction as their
    effect, which covers repeats outside that window.
- **Consumer failures:** up to 5 attempts, retried with backoff (`NakWithDelay`
  1s → 5s → 30s → 2m). After the last attempt, or immediately for a malformed message,
  the message is copied to the `DLQ` stream with the error attached, then terminated.

### What happens when things fail

| Failure | Outcome | Verified by |
|---|---|---|
| API crashes before commit | neither booking nor event exists | transaction semantics; `TestEvents_NoneWhenHoldRejected` |
| Relay dies mid-batch (published some, didn't commit) | rows stay unpublished; the restarted relay re-publishes them; JetStream drops the repeats | `TestRelay_KilledMidBatch_NoEventLost` (stream holds each of 10 events exactly once, in order) |
| Broker unavailable mid-batch | rows published so far are committed; the rest wait for the next batch | `TestRelay_PublishErrorMidBatch_KeepsProgress` |
| Worker `kill -9`'d while events are created | events wait in the outbox; published on restart | manual run: 5 events created while the worker was dead, all published and notified after restart |
| Several relays running | `SKIP LOCKED`: no row published twice concurrently | `TestRelay_ConcurrentRelays_EachRowOnce` (3 relays, 300 rows) |
| Same event delivered twice | inbox makes the second a no-op: one email | `TestConsumer_SameMessageTwice_SideEffectOnce` |
| Consumer's dependency fails | retried with backoff; the inbox row rolls back with the failure | `TestConsumer_TransientFailure_RetriesThenSendsOnce` |
| Failure persists / poison message | dead-lettered with error and delivery count, never silently dropped | `TestConsumer_ExhaustedRetries_GoToDLQ`, `TestConsumer_PoisonMessage_DeadLetteredImmediately` |

## Consequences

- **Positive:** an event is published if and only if its change committed. The API keeps
  working while NATS is down; events queue in Postgres and drain when it returns.
  Measured relay latency on the local stack is **2–14 ms** from commit to publish, thanks
  to `NOTIFY`.
- **At-least-once, not exactly-once:** every consumer must be idempotent. The inbox gives
  effectively-once for effects inside the consumer's database transaction. External
  effects (a real email API) remain at-least-once unless the provider accepts an
  idempotency key; pass the event id.
- **Ordering:** a single relay publishes in commit-id order. With several relays,
  `SKIP LOCKED` lets batches interleave, so consumers must not assume global order.
  Per-booking order is safe in practice: the transitions of one booking are causally
  ordered (a booking can't be confirmed before its hold commits). Consumers that need
  strict order should compare `occurred_at` / status against what they already have.
- **The relay holds a transaction while publishing:** one batch's row locks for up to the
  time it takes to publish 100 messages (single-digit ms locally; capped by a 30s batch
  timeout). Batches finish even during shutdown, because they run on a context detached
  from the shutdown signal.
- **Housekeeping:** published rows accumulate. The hourly `purge_outbox` job (ADR-004)
  deletes published rows after 7 days and inbox rows after 14. Inbox rows must outlive the
  stream's 7-day retention, since until then an event can still be redelivered.
- **Extra write per change:** one small insert in the same transaction. That's negligible
  next to the exclusion-constraint check the hold already pays for.
