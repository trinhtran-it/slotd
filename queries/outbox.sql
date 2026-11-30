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
