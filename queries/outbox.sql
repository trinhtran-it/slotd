-- name: InsertOutbox :one
INSERT INTO outbox (topic, aggregate_id, payload, headers)
VALUES (@topic, @aggregate_id, @payload, @headers)
RETURNING id;

-- Claim a batch for publishing. SKIP LOCKED lets several relays run without
-- blocking each other or publishing the same rows concurrently; the row locks
-- last until the relay's transaction ends.
-- name: ClaimOutbox :many
SELECT id, topic, payload, headers
FROM outbox
WHERE published_at IS NULL
ORDER BY id
LIMIT @batch_size
FOR UPDATE SKIP LOCKED;

-- name: MarkOutboxPublished :exec
UPDATE outbox SET published_at = now() WHERE id = ANY(@ids::bigint[]);

-- name: CountUnpublishedOutbox :one
SELECT count(*) FROM outbox WHERE published_at IS NULL;

-- name: InsertInbox :execrows
INSERT INTO inbox (consumer, message_id)
VALUES (@consumer, @message_id)
ON CONFLICT DO NOTHING;

-- Housekeeping, in batches so no single statement holds locks for long.
-- Oldest ids first via the primary key: old published rows are at the front.
-- name: PurgePublishedOutbox :execrows
DELETE FROM outbox
WHERE id IN (
  SELECT id FROM outbox
  WHERE published_at < now() - make_interval(secs => @older_than_seconds::float8)
  ORDER BY id
  LIMIT @batch_size
);

-- name: PurgeInbox :execrows
DELETE FROM inbox
WHERE (consumer, message_id) IN (
  SELECT consumer, message_id FROM inbox
  WHERE processed_at < now() - make_interval(secs => @older_than_seconds::float8)
  LIMIT @batch_size
);

-- Backlog for the outbox lag gauge: how many events wait, and how long the
-- oldest has waited. Reads only the partial index of unpublished rows.
-- name: OutboxBacklog :one
SELECT count(*) AS unpublished,
       COALESCE(EXTRACT(EPOCH FROM now() - min(created_at)), 0)::float8 AS lag_seconds
FROM outbox
WHERE published_at IS NULL;
