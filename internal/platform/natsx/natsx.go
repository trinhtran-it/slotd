// Package natsx connects to NATS and declares the JetStream streams slotd uses.
package natsx

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/trinhtran-it/slotd/internal/events"
)

// Stream names.
const (
	StreamBookings = "BOOKINGS"
	StreamDLQ      = "DLQ"
)

// DLQPrefix is prepended to an event's subject when it is dead-lettered.
const DLQPrefix = "dlq."

// DuplicateWindow is how long JetStream remembers Nats-Msg-Id values. A relay
// that re-publishes rows within this window after a crash creates no duplicates.
const DuplicateWindow = 2 * time.Minute

// Connect dials NATS, retrying forever on disconnects.
func Connect(url, name string, logger *slog.Logger) (*nats.Conn, error) {
	nc, err := nats.Connect(url,
		nats.Name(name),
		nats.MaxReconnects(-1),
		nats.DisconnectErrHandler(func(_ *nats.Conn, err error) {
			logger.Warn("nats disconnected", "err", err)
		}),
		nats.ReconnectHandler(func(c *nats.Conn) {
			logger.Info("nats reconnected", "url", c.ConnectedUrl())
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("connect nats: %w", err)
	}
	return nc, nil
}

// EnsureStreams creates or updates the streams. It is idempotent, so every
// worker can call it on startup.
func EnsureStreams(ctx context.Context, js jetstream.JetStream) error {
	streams := []jetstream.StreamConfig{
		{
			Name:       StreamBookings,
			Subjects:   []string{events.BookingSubjects},
			Storage:    jetstream.FileStorage,
			MaxAge:     7 * 24 * time.Hour,
			Duplicates: DuplicateWindow,
		},
		{
			Name:     StreamDLQ,
			Subjects: []string{DLQPrefix + ">"},
			Storage:  jetstream.FileStorage,
			MaxAge:   30 * 24 * time.Hour,
		},
	}
	for _, cfg := range streams {
		if _, err := js.CreateOrUpdateStream(ctx, cfg); err != nil {
			return fmt.Errorf("ensure stream %s: %w", cfg.Name, err)
		}
	}
	return nil
}

// HeaderCarrier adapts nats.Header to OpenTelemetry's TextMapCarrier, to
// carry trace context in message headers. NATS headers are case-sensitive, so
// keys are kept exactly as the propagator writes them ("traceparent");
// propagation.HeaderCarrier would canonicalize them to "Traceparent".
type HeaderCarrier nats.Header

// Get returns the value for key.
func (c HeaderCarrier) Get(key string) string { return nats.Header(c).Get(key) }

// Set sets key to value.
func (c HeaderCarrier) Set(key, value string) { nats.Header(c).Set(key, value) }

// Keys lists the header keys.
func (c HeaderCarrier) Keys() []string {
	keys := make([]string, 0, len(c))
	for k := range c {
		keys = append(keys, k)
	}
	return keys
}
