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
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"

	"github.com/trinhtran-it/slotd/internal/events"
	"github.com/trinhtran-it/slotd/internal/platform/db/sqlc"
)

// Enqueue records env for publishing. q must be bound to the caller's
// transaction (see db.WithTx); otherwise the atomicity guarantee is lost.
//
// The trace context of ctx (W3C traceparent) is stored in the row's headers,
// so the relay and the consumers continue the trace of the request that
// caused the event, even though they run later in another process.
func Enqueue(ctx context.Context, q *sqlc.Queries, aggregateID uuid.UUID, env events.Envelope) error {
	payload, err := json.Marshal(env)
	if err != nil {
		return fmt.Errorf("encode envelope: %w", err)
	}
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	headers, err := json.Marshal(carrier)
	if err != nil {
		return fmt.Errorf("encode headers: %w", err)
	}
	if _, err := q.InsertOutbox(ctx, sqlc.InsertOutboxParams{
		Topic:       env.Subject(),
		AggregateID: aggregateID,
		Payload:     payload,
		Headers:     headers,
	}); err != nil {
		return fmt.Errorf("insert outbox %s: %w", env.Type, err)
	}
	return nil
}
