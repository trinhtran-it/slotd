// Package notify consumes booking events and notifies customers (mock email:
// the LogSender logs instead of sending).
//
// Effectively-once processing: the event ID is inserted into the inbox table in
// the same transaction as the side effect. A redelivered event finds its ID
// already there and is acknowledged without repeating the effect. Failures are
// retried with backoff up to MaxDeliver attempts, then dead-lettered to the DLQ
// stream instead of blocking or being dropped.
//
// For effects outside the database (a real email API) the guarantee is
// at-least-once: if the process dies after sending but before committing, the
// event is redelivered and sent again. Pass the event ID to the provider as its
// idempotency key to close that gap.
package notify

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/trinhtran-it/slotd/internal/events"
	"github.com/trinhtran-it/slotd/internal/platform/db"
	"github.com/trinhtran-it/slotd/internal/platform/db/sqlc"
	"github.com/trinhtran-it/slotd/internal/platform/natsx"
)

// Headers added to dead-lettered messages.
const (
	HeaderDLQError      = "Slotd-Dlq-Error"
	HeaderDLQDeliveries = "Slotd-Dlq-Deliveries"
	HeaderDLQSubject    = "Slotd-Dlq-Original-Subject"
)

// Notification is what a customer is told.
type Notification struct {
	EventID    uuid.UUID
	BookingID  uuid.UUID
	CustomerID uuid.UUID
	Subject    string
	Body       string
}

// Sender delivers a notification.
type Sender interface {
	Send(ctx context.Context, n Notification) error
}

// LogSender is the mock email channel: it logs the notification.
type LogSender struct{ Logger *slog.Logger }

// Send logs n, under a span standing in for the call to an email provider.
func (s LogSender) Send(ctx context.Context, n Notification) error {
	ctx, span := tracer.Start(ctx, "send email", trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(attribute.String("notification.subject", n.Subject)))
	defer span.End()
	s.Logger.InfoContext(ctx, "notification sent (mock email)",
		"event_id", n.EventID, "booking_id", n.BookingID, "customer_id", n.CustomerID, "subject", n.Subject)
	return nil
}

var tracer = otel.Tracer("github.com/trinhtran-it/slotd/internal/notify")

// Options tune the consumer. Zero values take the defaults.
type Options struct {
	Name       string          // durable consumer name and inbox key, default "notifier"
	MaxDeliver int             // attempts before dead-lettering, default 5
	Backoff    []time.Duration // delay before retry n (last value repeats), default 1s, 5s, 30s, 2m
	AckWait    time.Duration   // redelivery if a handler neither acks nor naks (crash), default 30s
}

// Consumer processes booking events from JetStream.
type Consumer struct {
	pool   *pgxpool.Pool
	js     jetstream.JetStream
	sender Sender
	logger *slog.Logger
	opts   Options
}

// NewConsumer returns a consumer sending through sender.
func NewConsumer(pool *pgxpool.Pool, js jetstream.JetStream, sender Sender, logger *slog.Logger, opts Options) *Consumer {
	if opts.Name == "" {
		opts.Name = "notifier"
	}
	if opts.MaxDeliver <= 0 {
		opts.MaxDeliver = 5
	}
	if len(opts.Backoff) == 0 {
		opts.Backoff = []time.Duration{time.Second, 5 * time.Second, 30 * time.Second, 2 * time.Minute}
	}
	if opts.AckWait <= 0 {
		opts.AckWait = 30 * time.Second
	}
	return &Consumer{pool: pool, js: js, sender: sender, logger: logger, opts: opts}
}

// Run consumes until ctx is cancelled, then stops fetching and lets the
// message in hand finish.
func (c *Consumer) Run(ctx context.Context) error {
	cons, err := c.js.CreateOrUpdateConsumer(ctx, natsx.StreamBookings, jetstream.ConsumerConfig{
		Durable:       c.opts.Name,
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       c.opts.AckWait,
		MaxDeliver:    c.opts.MaxDeliver,
		FilterSubject: events.BookingSubjects,
	})
	if err != nil {
		return fmt.Errorf("create consumer %s: %w", c.opts.Name, err)
	}

	// Handlers finish their message even after shutdown starts.
	handleCtx := context.WithoutCancel(ctx)
	cc, err := cons.Consume(
		func(msg jetstream.Msg) { c.handle(handleCtx, msg) },
		jetstream.PullMaxMessages(10), // small buffer: undelivered messages wait in the stream, not in memory
		jetstream.ConsumeErrHandler(func(_ jetstream.ConsumeContext, err error) {
			c.logger.WarnContext(ctx, "consume error", "consumer", c.opts.Name, "err", err)
		}),
	)
	if err != nil {
		return fmt.Errorf("consume: %w", err)
	}
	<-ctx.Done()
	cc.Stop() // buffered, unacked messages are redelivered later
	<-cc.Closed()
	return nil
}

// errPermanent marks failures that retrying cannot fix.
var errPermanent = errors.New("permanent failure")

// handle processes one delivery and acks, retries or dead-letters it.
func (c *Consumer) handle(ctx context.Context, msg jetstream.Msg) {
	meta, err := msg.Metadata()
	if err != nil {
		c.logger.ErrorContext(ctx, "message metadata", "err", err)
		_ = msg.Nak()
		return
	}
	log := c.logger.With("consumer", c.opts.Name, "subject", msg.Subject(),
		"stream_seq", meta.Sequence.Stream, "delivery", meta.NumDelivered)

	// Continue the trace from the publisher (and so from the request that
	// caused the event), carried in the message headers.
	ctx = otel.GetTextMapPropagator().Extract(ctx, natsx.HeaderCarrier(msg.Headers()))
	ctx, span := tracer.Start(ctx, "process "+msg.Subject(),
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(
			attribute.String("messaging.system", "nats"),
			attribute.String("messaging.destination.name", msg.Subject()),
			attribute.String("messaging.consumer.group.name", c.opts.Name),
			attribute.Int64("messaging.nats.delivery", int64(meta.NumDelivered)), //nolint:gosec // small count
		))
	defer span.End()

	err = c.process(ctx, msg.Data())
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "processing failed")
	}
	switch {
	case err == nil:
		if ackErr := msg.DoubleAck(ctx); ackErr != nil {
			// Redelivery will hit the inbox and be acked then.
			log.WarnContext(ctx, "ack failed", "err", ackErr)
		}
	case errors.Is(err, errPermanent) || meta.NumDelivered >= uint64(c.opts.MaxDeliver): //nolint:gosec // positive config value
		c.deadLetter(ctx, log, msg, meta, err)
	default:
		delay := c.backoff(meta.NumDelivered)
		log.WarnContext(ctx, "processing failed; will retry", "err", err, "retry_in", delay)
		if err := msg.NakWithDelay(delay); err != nil {
			log.ErrorContext(ctx, "nak failed", "err", err)
		}
	}
}

// process runs the side effect for an event at most once per consumer.
func (c *Consumer) process(ctx context.Context, data []byte) error {
	var env events.Envelope
	if err := json.Unmarshal(data, &env); err != nil || env.ID == uuid.Nil {
		return fmt.Errorf("%w: malformed envelope: %v", errPermanent, err) //nolint:errorlint // err is context only
	}
	n, ok, err := notificationFor(env)
	if err != nil {
		return fmt.Errorf("%w: %w", errPermanent, err)
	}
	if !ok {
		return nil // an event this consumer does not act on (e.g. a newer version)
	}

	return db.WithTx(ctx, c.pool, func(q *sqlc.Queries) error {
		inserted, err := q.InsertInbox(ctx, sqlc.InsertInboxParams{Consumer: c.opts.Name, MessageID: env.ID.String()})
		if err != nil {
			return fmt.Errorf("inbox: %w", err)
		}
		if inserted == 0 {
			c.logger.DebugContext(ctx, "duplicate event skipped", "consumer", c.opts.Name, "event_id", env.ID)
			return nil
		}
		// Fails → transaction rolls back → inbox row gone → the retry runs again.
		return c.sender.Send(ctx, n)
	})
}

func (c *Consumer) backoff(delivered uint64) time.Duration {
	i := int(delivered) - 1 //nolint:gosec // delivery counts are small
	if i >= len(c.opts.Backoff) {
		i = len(c.opts.Backoff) - 1
	}
	return c.opts.Backoff[max(i, 0)]
}

// deadLetter copies msg to the DLQ stream with the failure attached, then
// terminates it. If the copy fails the message is nak'ed instead, so it is
// never acknowledged without being stored somewhere.
func (c *Consumer) deadLetter(ctx context.Context, log *slog.Logger, msg jetstream.Msg, meta *jetstream.MsgMetadata, cause error) {
	dlq := &nats.Msg{Subject: natsx.DLQPrefix + msg.Subject(), Data: msg.Data(), Header: nats.Header{}}
	for k, v := range msg.Headers() {
		dlq.Header[k] = v
	}
	dlq.Header.Set(HeaderDLQError, cause.Error())
	dlq.Header.Set(HeaderDLQDeliveries, strconv.FormatUint(meta.NumDelivered, 10))
	dlq.Header.Set(HeaderDLQSubject, msg.Subject())
	dlq.Header.Set(jetstream.MsgIDHeader, fmt.Sprintf("%s-%d", c.opts.Name, meta.Sequence.Stream))

	if _, err := c.js.PublishMsg(ctx, dlq); err != nil {
		log.ErrorContext(ctx, "dead-letter publish failed; message kept for redelivery", "err", err, "cause", cause)
		_ = msg.NakWithDelay(c.backoff(meta.NumDelivered))
		return
	}
	log.ErrorContext(ctx, "message dead-lettered", "cause", cause)
	if err := msg.Term(); err != nil {
		log.ErrorContext(ctx, "term failed", "err", err)
	}
}

var subjects = map[string]string{
	events.TypeBookingHeld:        "Your slot is on hold",
	events.TypeBookingConfirmed:   "Your booking is confirmed",
	events.TypeBookingCancelled:   "Your booking was cancelled",
	events.TypeBookingExpired:     "Your hold expired",
	events.TypeBookingReminderDue: "Reminder: your booking is coming up",
}

// notificationFor maps a v1 booking event to a notification. ok is false for
// events this consumer ignores.
func notificationFor(env events.Envelope) (Notification, bool, error) {
	subject, known := subjects[env.Type]
	if !known || env.Version != 1 {
		return Notification{}, false, nil
	}
	var b events.Booking
	if err := json.Unmarshal(env.Data, &b); err != nil {
		return Notification{}, false, fmt.Errorf("decode %s data: %w", env.Type, err)
	}
	body := fmt.Sprintf("Booking %s from %s to %s is %s.", b.BookingID,
		b.Start.Format(time.RFC3339), b.End.Format(time.RFC3339), b.Status)
	switch {
	case env.Type == events.TypeBookingHeld && b.HoldExpiresAt != nil:
		body += fmt.Sprintf(" Confirm before %s to keep it.", b.HoldExpiresAt.Format(time.RFC3339))
	case env.Type == events.TypeBookingReminderDue:
		body = fmt.Sprintf("Booking %s starts at %s.", b.BookingID, b.Start.Format(time.RFC3339))
	}
	return Notification{EventID: env.ID, BookingID: b.BookingID, CustomerID: b.CustomerID, Subject: subject, Body: body}, true, nil
}
