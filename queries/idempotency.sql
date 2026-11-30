-- Acquire inserts a new in_progress key, or takes over an in_progress key for
-- the same request whose lease has lapsed (its owner crashed). Returns no row
-- if the key exists and cannot be taken.
-- name: AcquireIdempotencyKey :one
INSERT INTO idempotency_keys (key, request_hash, status)
VALUES (@key, @request_hash, 'in_progress')
ON CONFLICT (key) DO UPDATE SET locked_at = now()
WHERE idempotency_keys.status = 'in_progress'
  AND idempotency_keys.request_hash = EXCLUDED.request_hash
  AND idempotency_keys.locked_at < now() - make_interval(secs => @lease_seconds::float8)
RETURNING key;

-- name: GetIdempotencyKey :one
SELECT key, request_hash, status,
  COALESCE(response_code, 0)::integer AS response_code,
  COALESCE(response_headers, '{}'::jsonb)::jsonb AS response_headers,
  COALESCE(response_body, ''::bytea)::bytea AS response_body
FROM idempotency_keys
WHERE key = @key;

-- name: CompleteIdempotencyKey :execrows
UPDATE idempotency_keys
SET status = 'completed',
    response_code = @response_code::integer,
    response_headers = @response_headers::jsonb,
    response_body = @response_body::bytea,
    completed_at = now()
WHERE key = @key AND status = 'in_progress';

-- name: ReleaseIdempotencyKey :exec
DELETE FROM idempotency_keys WHERE key = @key AND status = 'in_progress';

-- name: PurgeIdempotencyKeys :execrows
DELETE FROM idempotency_keys
WHERE key IN (
  SELECT key FROM idempotency_keys
  WHERE created_at < now() - make_interval(secs => @older_than_seconds::float8)
  LIMIT @batch_size
);
