-- ON CONFLICT DO NOTHING (rather than catching 23P01) matters under
-- concurrency: a plain INSERT of conflicting ranges can deadlock (40P01), each
-- transaction waiting on the other's uncommitted row. Speculative insertion
-- avoids that; a conflict returns no row, which the store maps to ErrSlotTaken.
-- name: InsertHold :one
INSERT INTO bookings (id, provider_id, customer_id, during, status, hold_expires_at)
VALUES (
  @id,
  @provider_id,
  @customer_id,
  tstzrange(@start_at::timestamptz, @end_at::timestamptz, '[)'),
  'held',
  now() + make_interval(secs => @hold_ttl_seconds::float8)
)
ON CONFLICT ON CONSTRAINT bookings_no_overlap DO NOTHING
RETURNING id, provider_id, customer_id,
  lower(during)::timestamptz AS start_at,
  upper(during)::timestamptz AS end_at,
  status, hold_expires_at, created_at, updated_at;

-- The exclusion constraint cannot reference now(), so a lapsed hold keeps
-- blocking its range until something marks it expired. Holding a range first
-- expires lapsed holds overlapping it (same transaction); the scheduler
-- expires the rest.
-- name: ExpireLapsedHolds :many
UPDATE bookings
SET status = 'expired', updated_at = now()
WHERE provider_id = @provider_id
  AND status = 'held'
  AND hold_expires_at <= now()
  AND during && tstzrange(@start_at::timestamptz, @end_at::timestamptz, '[)')
RETURNING id, provider_id, customer_id,
  lower(during)::timestamptz AS start_at,
  upper(during)::timestamptz AS end_at,
  status, hold_expires_at, created_at, updated_at;

-- Conditional update: the WHERE clause is the state machine guard, so there is
-- no read-then-write race. Zero rows means the transition is not allowed.
-- name: ConfirmHold :one
UPDATE bookings
SET status = 'confirmed', updated_at = now()
WHERE id = @id AND status = 'held' AND hold_expires_at > now()
RETURNING id, provider_id, customer_id,
  lower(during)::timestamptz AS start_at,
  upper(during)::timestamptz AS end_at,
  status, hold_expires_at, created_at, updated_at;

-- name: CancelBooking :one
UPDATE bookings
SET status = 'cancelled', updated_at = now()
WHERE id = @id
  AND (status = 'confirmed' OR (status = 'held' AND hold_expires_at > now()))
RETURNING id, provider_id, customer_id,
  lower(during)::timestamptz AS start_at,
  upper(during)::timestamptz AS end_at,
  status, hold_expires_at, created_at, updated_at;

-- name: GetBooking :one
SELECT id, provider_id, customer_id,
  lower(during)::timestamptz AS start_at,
  upper(during)::timestamptz AS end_at,
  status, hold_expires_at, created_at, updated_at
FROM bookings
WHERE id = @id;

-- Bookings that currently block their range: confirmed, or held and not lapsed.
-- The status IN (...) term lets the planner use the partial exclusion index.
-- name: ListBusyIntervals :many
SELECT lower(during)::timestamptz AS start_at,
       upper(during)::timestamptz AS end_at
FROM bookings
WHERE provider_id = @provider_id
  AND status IN ('held', 'confirmed')
  AND (status = 'confirmed' OR hold_expires_at > now())
  AND during && tstzrange(@from_at::timestamptz, @to_at::timestamptz, '[)')
ORDER BY lower(during);

-- Run by the expire_hold job at hold_expires_at. Zero rows means there is
-- nothing to do (confirmed, cancelled, or already expired lazily), which makes
-- the job idempotent.
-- name: ExpireHold :one
UPDATE bookings
SET status = 'expired', updated_at = now()
WHERE id = @id AND status = 'held' AND hold_expires_at <= now()
RETURNING id, provider_id, customer_id,
  lower(during)::timestamptz AS start_at,
  upper(during)::timestamptz AS end_at,
  status, hold_expires_at, created_at, updated_at;

-- Run by the send_reminder job. Only a confirmed booking that has not started
-- and has not been reminded yet matches, so a repeated run is a no-op.
-- name: MarkReminderSent :one
UPDATE bookings
SET reminder_sent_at = now()
WHERE id = @id
  AND status = 'confirmed'
  AND reminder_sent_at IS NULL
  AND lower(during) > now()
RETURNING id, provider_id, customer_id,
  lower(during)::timestamptz AS start_at,
  upper(during)::timestamptz AS end_at,
  status, hold_expires_at, created_at, updated_at,
  reminder_sent_at::timestamptz AS reminder_sent_at;
