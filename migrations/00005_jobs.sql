-- +goose Up
-- Delayed-job queue (see ADR-004). Workers claim due jobs with
-- FOR UPDATE SKIP LOCKED and hold them under a lease; the reaper requeues jobs
-- whose lease lapsed because their worker died.
CREATE TABLE jobs (
  id           bigserial   PRIMARY KEY,
  kind         text        NOT NULL CHECK (length(kind) BETWEEN 1 AND 100),
  payload      jsonb       NOT NULL DEFAULT '{}',
  run_at       timestamptz NOT NULL DEFAULT now(),
  status       text        NOT NULL DEFAULT 'queued'
                           CHECK (status IN ('queued', 'running', 'succeeded', 'dead')),
  attempts     integer     NOT NULL DEFAULT 0 CHECK (attempts >= 0),
  max_attempts integer     NOT NULL CHECK (max_attempts > 0),
  locked_by    text,
  locked_until timestamptz,
  last_error   text,
  -- Optional idempotent-enqueue key: a second enqueue with the same key is a
  -- no-op (one expiry job per hold, one periodic run per time bucket).
  dedup_key    text        UNIQUE,
  created_at   timestamptz NOT NULL DEFAULT now(),
  finished_at  timestamptz,
  CONSTRAINT jobs_running_is_locked
    CHECK (status <> 'running' OR (locked_by IS NOT NULL AND locked_until IS NOT NULL))
);

-- Claim (status = 'queued' AND run_at <= now()) and reaper (status = 'running')
-- both start from this index.
CREATE INDEX jobs_status_run_at ON jobs (status, run_at);
-- Purge of finished jobs.
CREATE INDEX jobs_finished_at ON jobs (finished_at) WHERE status IN ('succeeded', 'dead');

-- Purge of old inbox rows (outbox rows are purged in id order via the primary key).
CREATE INDEX inbox_processed_at ON inbox (processed_at);

-- The send_reminder job sets this with a conditional UPDATE, so a job that
-- runs twice still emits one reminder.
ALTER TABLE bookings ADD COLUMN reminder_sent_at timestamptz;

-- +goose Down
ALTER TABLE bookings DROP COLUMN reminder_sent_at;
DROP INDEX inbox_processed_at;
DROP TABLE jobs;
