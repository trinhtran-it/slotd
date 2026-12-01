-- Returns 0 rows affected if a job with the same dedup_key already exists.
-- name: EnqueueJob :execrows
INSERT INTO jobs (kind, payload, run_at, max_attempts, dedup_key)
VALUES (@kind, @payload, COALESCE(sqlc.narg('run_at')::timestamptz, now()), @max_attempts, sqlc.narg('dedup_key'))
ON CONFLICT (dedup_key) DO NOTHING;

-- Claims up to batch_size due jobs this worker has handlers for. SKIP LOCKED
-- lets concurrent workers claim disjoint jobs without waiting on each other.
--
-- The candidate set is a MATERIALIZED CTE rather than `WHERE id IN (SELECT ...
-- LIMIT n FOR UPDATE SKIP LOCKED)`: if the planner put that subquery on the
-- inner side of a nested loop it could re-run it, and with SKIP LOCKED a
-- re-run can return different rows, claiming more than n jobs.
-- name: ClaimJobs :many
WITH next AS MATERIALIZED (
  SELECT id FROM jobs
  WHERE status = 'queued'
    AND run_at <= now()
    AND kind = ANY(@kinds::text[])
  ORDER BY run_at, id
  LIMIT @batch_size
  FOR UPDATE SKIP LOCKED
)
UPDATE jobs
SET status = 'running',
    locked_by = @worker_id::text,
    locked_until = now() + make_interval(secs => @lease_seconds::float8),
    attempts = attempts + 1
FROM next
WHERE jobs.id = next.id
RETURNING jobs.*;

-- Every completion is guarded by locked_by: if this worker's lease lapsed and
-- the job was reaped (and maybe claimed by another worker), 0 rows are
-- affected and the stale worker must not overwrite the job's state.

-- name: CompleteJob :execrows
UPDATE jobs
SET status = 'succeeded', locked_by = NULL, locked_until = NULL, finished_at = now()
WHERE id = @id AND status = 'running' AND locked_by = @worker_id::text;

-- name: RetryJob :execrows
UPDATE jobs
SET status = 'queued', locked_by = NULL, locked_until = NULL,
    run_at = now() + make_interval(secs => @delay_seconds::float8),
    last_error = @last_error::text
WHERE id = @id AND status = 'running' AND locked_by = @worker_id::text;

-- name: BuryJob :execrows
UPDATE jobs
SET status = 'dead', locked_by = NULL, locked_until = NULL, finished_at = now(),
    last_error = @last_error::text
WHERE id = @id AND status = 'running' AND locked_by = @worker_id::text;

-- Puts back a job interrupted by shutdown without charging the attempt: the
-- job did not fail, the worker went away.
-- name: ReleaseJob :execrows
UPDATE jobs
SET status = 'queued', locked_by = NULL, locked_until = NULL,
    run_at = now(), attempts = attempts - 1,
    last_error = @last_error::text
WHERE id = @id AND status = 'running' AND locked_by = @worker_id::text;

-- Requeues running jobs whose lease lapsed (their worker crashed or hung).
-- The attempt counts: a job that kills its worker every time must end up dead,
-- not loop forever. In SET, locked_by still refers to the old value.
-- name: ReapJobs :many
UPDATE jobs
SET status = CASE WHEN attempts >= max_attempts THEN 'dead' ELSE 'queued' END,
    finished_at = CASE WHEN attempts >= max_attempts THEN now() END,
    run_at = now(),
    last_error = 'lease expired: worker ' || locked_by || ' stopped responding',
    locked_by = NULL,
    locked_until = NULL
WHERE status = 'running' AND locked_until < now()
RETURNING id, kind, status, attempts;

-- name: PurgeFinishedJobs :execrows
DELETE FROM jobs
WHERE id IN (
  SELECT id FROM jobs
  WHERE (status = 'succeeded' AND finished_at < now() - make_interval(secs => @succeeded_older_than_seconds::float8))
     OR (status = 'dead' AND finished_at < now() - make_interval(secs => @dead_older_than_seconds::float8))
  LIMIT @batch_size
);

-- Queue state per kind for the queue-depth gauges. lag_seconds is how long
-- the most overdue due job has been waiting to be claimed.
-- name: JobQueueStats :many
SELECT kind,
       count(*) FILTER (WHERE status = 'queued' AND run_at <= now()) AS due,
       count(*) FILTER (WHERE status = 'queued' AND run_at > now()) AS scheduled,
       count(*) FILTER (WHERE status = 'running') AS running,
       count(*) FILTER (WHERE status = 'dead') AS dead,
       COALESCE(EXTRACT(EPOCH FROM max(now() - run_at) FILTER (WHERE status = 'queued' AND run_at <= now())), 0)::float8 AS lag_seconds
FROM jobs
WHERE status IN ('queued', 'running', 'dead')
GROUP BY kind
ORDER BY kind;
