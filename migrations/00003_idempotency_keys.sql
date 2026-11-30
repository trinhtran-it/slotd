-- +goose Up
-- Stored results of mutating requests keyed by the client's Idempotency-Key.
CREATE TABLE idempotency_keys (
  key              text        PRIMARY KEY CHECK (length(key) BETWEEN 1 AND 255),
  request_hash     bytea       NOT NULL, -- sha256 of method, path and canonical JSON body
  status           text        NOT NULL CHECK (status IN ('in_progress', 'completed')),
  response_code    integer,
  response_headers jsonb,
  response_body    bytea,
  created_at       timestamptz NOT NULL DEFAULT now(),
  locked_at        timestamptz NOT NULL DEFAULT now(), -- lease start; stale in_progress keys can be taken over
  completed_at     timestamptz,
  CONSTRAINT idempotency_completed_has_response
    CHECK (status <> 'completed' OR (response_code IS NOT NULL AND response_body IS NOT NULL))
);

-- Keys older than 24h are purged by a periodic job (Phase 4).
CREATE INDEX idempotency_keys_created_at ON idempotency_keys (created_at);

-- +goose Down
DROP TABLE idempotency_keys;
