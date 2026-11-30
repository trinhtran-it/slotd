// Package outbox implements the transactional outbox.
//
// Writers call Enqueue inside the same database transaction as the state
// change the event describes, so the event exists if and only if the change
// committed. The Relay (worker binary) later claims unpublished rows, publishes
// them to NATS JetStream and marks them published.
//
// Delivery is at-least-once: a relay that dies after publishing but before
// committing "published" will publish those rows again. JetStream drops such
// repeats within its duplicate window (Nats-Msg-Id = outbox id); consumers must
// still be idempotent (see package notify's inbox).
package outbox

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/google/uuid"

	"github.com/trinhtran-it/slotd/internal/events"
	"github.com/trinhtran-it/slotd/internal/platform/db/sqlc"
)

// Enqueue records env for publishing. q must be bound to the caller's
// transaction (see db.WithTx); otherwise the atomicity guarantee is lost.
func Enqueue(ctx context.Context, q *sqlc.Queries, aggregateID uuid.UUID, env events.Envelope) error {
	payload, err := json.Marshal(env)
	if err != nil {
		return fmt.Errorf("encode envelope: %w", err)
	}
	if _, err := q.InsertOutbox(ctx, sqlc.InsertOutboxParams{
		Topic:       env.Subject(),
		AggregateID: aggregateID,
		Payload:     payload,
		Headers:     []byte(`{}`),
	}); err != nil {
		return fmt.Errorf("insert outbox %s: %w", env.Type, err)
	}
	return nil
}
