package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"strconv"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/trinhtran-it/slotd/internal/platform/db"
	"github.com/trinhtran-it/slotd/internal/platform/db/sqlc"
)

// Message is one outbox row on its way to the broker.
type Message struct {
	ID      int64 // outbox id; used as the broker's deduplication ID
	Subject string
	Payload []byte
	Headers map[string]string
}

// DedupID is the broker-side deduplication ID for m.
func (m Message) DedupID() string { return strconv.FormatInt(m.ID, 10) }

// Publisher sends one message and returns once the broker has persisted it.
type Publisher interface {
	Publish(ctx context.Context, m Message) error
}

// Options tune the relay. Zero values take the defaults.
type Options struct {
	BatchSize    int           // rows claimed per transaction, default 100
	PollInterval time.Duration // fallback wake-up when no NOTIFY arrives, default 1s
	BatchTimeout time.Duration // upper bound for one claim-publish-mark cycle, default 30s
}

// Relay moves committed outbox rows to the broker.
type Relay struct {
	pool   *pgxpool.Pool
	pub    Publisher
	logger *slog.Logger
	opts   Options
}

// NewRelay returns a relay publishing through pub.
func NewRelay(pool *pgxpool.Pool, pub Publisher, logger *slog.Logger, opts Options) *Relay {
	if opts.BatchSize <= 0 {
		opts.BatchSize = 100
	}
	if opts.PollInterval <= 0 {
		opts.PollInterval = time.Second
	}
	if opts.BatchTimeout <= 0 {
		opts.BatchTimeout = 30 * time.Second
	}
	return &Relay{pool: pool, pub: pub, logger: logger, opts: opts}
}

// Run relays until ctx is cancelled. It drains the outbox whenever woken by a
// Postgres NOTIFY (sent on commit of new rows) or by the poll interval.
// The batch in flight when ctx is cancelled is allowed to finish.
func (r *Relay) Run(ctx context.Context) error {
	wake := make(chan struct{}, 1)
	var wg sync.WaitGroup
	wg.Go(func() { r.listen(ctx, wake) })
	defer wg.Wait() // never leak the listener goroutine

	ticker := time.NewTicker(r.opts.PollInterval)
	defer ticker.Stop()
	for {
		r.drain(ctx)
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		case <-wake:
		}
	}
}

// drain relays batches until the outbox is empty, an error occurs, or ctx ends.
func (r *Relay) drain(ctx context.Context) {
	for ctx.Err() == nil {
		n, err := r.RelayBatch(ctx)
		if err != nil {
			r.logger.ErrorContext(ctx, "outbox relay batch failed", "err", err, "published", n)
			return // retry on the next tick
		}
		if n < r.opts.BatchSize {
			return
		}
	}
}

// RelayBatch claims up to BatchSize unpublished rows, publishes them in id
// order and marks the published ones, all in one transaction. It returns the
// number marked published.
//
// If publishing fails part-way, the rows already published are still marked
// and committed and the error is returned; the rest stay for the next batch.
// If the process dies part-way, nothing commits: every claimed row is
// published again later (the broker deduplicates; consumers are idempotent).
//
// The batch runs on a context detached from ctx's cancellation (bounded by
// BatchTimeout), so a shutdown signal does not abort it half-way.
func (r *Relay) RelayBatch(ctx context.Context) (int, error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.opts.BatchTimeout)
	defer cancel()

	var published int
	var pubErr error
	err := db.WithTx(ctx, r.pool, func(q *sqlc.Queries) error {
		rows, err := q.ClaimOutbox(ctx, int32(r.opts.BatchSize)) //nolint:gosec // small positive config value
		if err != nil {
			return fmt.Errorf("claim outbox: %w", err)
		}
		done := make([]int64, 0, len(rows))
		for _, row := range rows {
			m, err := toMessage(row)
			if err == nil {
				err = r.publish(ctx, m)
			}
			if err != nil {
				pubErr = fmt.Errorf("publish outbox %d (%s): %w", row.ID, row.Topic, err)
				break
			}
			done = append(done, row.ID)
		}
		if len(done) == 0 {
			return nil
		}
		if err := q.MarkOutboxPublished(ctx, done); err != nil {
			return fmt.Errorf("mark published: %w", err)
		}
		published = len(done)
		return nil
	})
	if err == nil {
		publishedTotal.Add(float64(published))
	}
	if err != nil {
		return 0, err
	}
	return published, pubErr
}

var tracer = otel.Tracer("github.com/trinhtran-it/slotd/internal/outbox")

// publish sends m under a producer span that continues the trace stored with
// the row (the request that wrote the event), and passes this span's context
// on in the message headers, so the consumer's span becomes its child.
func (r *Relay) publish(ctx context.Context, m Message) error {
	prop := otel.GetTextMapPropagator()
	ctx = prop.Extract(ctx, propagation.MapCarrier(m.Headers))
	ctx, span := tracer.Start(ctx, "publish "+m.Subject,
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(
			attribute.String("messaging.system", "nats"),
			attribute.String("messaging.destination.name", m.Subject),
			attribute.String("messaging.message.id", m.DedupID()),
		))
	defer span.End()

	m.Headers = maps.Clone(m.Headers)
	prop.Inject(ctx, propagation.MapCarrier(m.Headers))
	err := r.pub.Publish(ctx, m)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "publish failed")
	}
	return err
}

func toMessage(row sqlc.ClaimOutboxRow) (Message, error) {
	headers := map[string]string{}
	if err := json.Unmarshal(row.Headers, &headers); err != nil {
		return Message{}, fmt.Errorf("decode headers: %w", err)
	}
	return Message{ID: row.ID, Subject: row.Topic, Payload: row.Payload, Headers: headers}, nil
}

// listen forwards Postgres NOTIFYs on channel "outbox" to wake. It is
// best-effort: on any error it backs off and reconnects, and polling covers
// the gap.
func (r *Relay) listen(ctx context.Context, wake chan<- struct{}) {
	for ctx.Err() == nil {
		err := r.listenOnce(ctx, wake)
		if ctx.Err() != nil {
			return
		}
		r.logger.WarnContext(ctx, "outbox listener disconnected; relying on polling", "err", err)
		select {
		case <-ctx.Done():
			return
		case <-time.After(5 * time.Second):
		}
	}
}

func (r *Relay) listenOnce(ctx context.Context, wake chan<- struct{}) error {
	pc, err := r.pool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("acquire: %w", err)
	}
	conn := pc.Hijack() // dedicated connection; LISTEN state must not return to the pool
	defer func() { _ = conn.Close(context.WithoutCancel(ctx)) }()

	if _, err := conn.Exec(ctx, "LISTEN outbox"); err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	for {
		if _, err := conn.WaitForNotification(ctx); err != nil {
			if errors.Is(err, context.Canceled) {
				return nil
			}
			return fmt.Errorf("wait for notification: %w", err)
		}
		select {
		case wake <- struct{}{}:
		default: // a wake-up is already pending
		}
	}
}
