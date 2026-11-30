-- +goose Up
-- Transactional outbox: events are inserted in the same transaction as the
-- state change they describe; the relay publishes them to NATS afterwards.
CREATE TABLE outbox (
  id           bigserial   PRIMARY KEY,
  topic        text        NOT NULL,              -- NATS subject, e.g. booking.held.v1
  aggregate_id uuid        NOT NULL,              -- the booking the event is about
  payload      jsonb       NOT NULL,              -- event envelope
  headers      jsonb       NOT NULL DEFAULT '{}', -- extra message headers (trace context later)
  created_at   timestamptz NOT NULL DEFAULT now(),
  published_at timestamptz
);

-- The relay only ever scans unpublished rows; keep that index tiny.
CREATE INDEX outbox_unpublished ON outbox (id) WHERE published_at IS NULL;

-- Wake the relay when events are committed (NOTIFY is delivered at commit),
-- so it need not poll aggressively. Polling remains the fallback.
-- +goose StatementBegin
CREATE FUNCTION outbox_notify() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  PERFORM pg_notify('outbox', '');
  RETURN NULL;
END;
$$;
-- +goose StatementEnd

CREATE TRIGGER outbox_notify
  AFTER INSERT ON outbox
  FOR EACH STATEMENT EXECUTE FUNCTION outbox_notify();

-- Inbox: message IDs a consumer has already processed. Inserting the ID in the
-- same transaction as the consumer's effect makes redeliveries no-ops.
CREATE TABLE inbox (
  consumer     text        NOT NULL,
  message_id   text        NOT NULL,
  processed_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (consumer, message_id)
);

-- +goose Down
DROP TABLE inbox;
DROP TRIGGER outbox_notify ON outbox;
DROP FUNCTION outbox_notify();
DROP TABLE outbox;
