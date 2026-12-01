//go:build integration

package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/trinhtran-it/slotd/internal/events"
	"github.com/trinhtran-it/slotd/internal/platform/db"
	"github.com/trinhtran-it/slotd/internal/platform/db/dbtest"
	"github.com/trinhtran-it/slotd/internal/platform/db/sqlc"
	"github.com/trinhtran-it/slotd/internal/platform/natsx"
	"github.com/trinhtran-it/slotd/internal/platform/natsx/natstest"
)

var (
	testPool *pgxpool.Pool
	testNATS *natstest.Server
)

func TestMain(m *testing.M) {
	ctx := context.Background()
	tdb, err := dbtest.Start(ctx)
	if err != nil {
		fmt.Fprintln(os.Stderr, "postgres:", err)
		os.Exit(1)
	}
	ns, err := natstest.Start(ctx)
	if err != nil {
		tdb.Close()
		fmt.Fprintln(os.Stderr, "nats:", err)
		os.Exit(1)
	}
	testPool, testNATS = tdb.Pool, ns
	code := m.Run()
	ns.Close()
	tdb.Close()
	os.Exit(code)
}

// Tests in this package share one outbox table and stream, so they run
// sequentially and each starts from a clean slate.
func reset(t *testing.T) {
	t.Helper()
	if _, err := testPool.Exec(t.Context(), `UPDATE outbox SET published_at = now() WHERE published_at IS NULL`); err != nil {
		t.Fatal(err)
	}
	if err := testNATS.Reset(t.Context()); err != nil {
		t.Fatal(err)
	}
}

var discard = slog.New(slog.NewTextHandler(io.Discard, nil))

// enqueue commits n events and returns their IDs in order.
func enqueue(t *testing.T, n int) []uuid.UUID {
	t.Helper()
	ids := make([]uuid.UUID, 0, n)
	err := db.WithTx(t.Context(), testPool, func(q *sqlc.Queries) error {
		for i := range n {
			env, err := events.New(events.TypeBookingHeld, time.Now(), map[string]int{"i": i})
			if err != nil {
				return err
			}
			if err := Enqueue(t.Context(), q, uuid.New(), env); err != nil {
				return err
			}
			ids = append(ids, env.ID)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return ids
}

func unpublished(t *testing.T) int64 {
	t.Helper()
	n, err := sqlc.New(testPool).CountUnpublishedOutbox(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// streamEventIDs returns the event IDs stored in the BOOKINGS stream, in order.
func streamEventIDs(t *testing.T) []uuid.UUID {
	t.Helper()
	ctx := t.Context()
	st, err := testNATS.JS.Stream(ctx, natsx.StreamBookings)
	if err != nil {
		t.Fatal(err)
	}
	info, err := st.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var ids []uuid.UUID
	for seq := info.State.FirstSeq; seq <= info.State.LastSeq && info.State.Msgs > 0; seq++ {
		raw, err := st.GetMsg(ctx, seq)
		if errors.Is(err, jetstream.ErrMsgNotFound) {
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		var env events.Envelope
		if err := json.Unmarshal(raw.Data, &env); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, env.ID)
	}
	return ids
}

func TestRelay_PublishesInOrderAndMarksPublished(t *testing.T) {
	reset(t)
	want := enqueue(t, 25)

	relay := NewRelay(testPool, NewJetStreamPublisher(testNATS.JS), discard, Options{BatchSize: 10})
	total := 0
	for {
		n, err := relay.RelayBatch(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		total += n
		if n == 0 {
			break
		}
	}

	if total != 25 || unpublished(t) != 0 {
		t.Fatalf("published %d, unpublished left %d; want 25 and 0", total, unpublished(t))
	}
	got := streamEventIDs(t)
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("stream order differs from outbox order:\n got %v\nwant %v", got, want)
	}
}

// crashingPublisher publishes `before` messages, then panics, standing in for
// the relay process dying mid-batch.
type crashingPublisher struct {
	next   Publisher
	before int
	sent   int
}

func (p *crashingPublisher) Publish(ctx context.Context, m Message) error {
	if p.sent == p.before {
		panic("relay killed mid-batch")
	}
	p.sent++
	return p.next.Publish(ctx, m)
}

// TestRelay_KilledMidBatch_NoEventLost: the relay dies after publishing 4 of 10
// claimed rows, before its transaction commits. Postgres rolls back, so all 10
// are still unpublished. A restarted relay publishes all 10 again; JetStream
// drops the 4 repeats by Nats-Msg-Id, so the stream holds each event exactly once.
func TestRelay_KilledMidBatch_NoEventLost(t *testing.T) {
	reset(t)
	want := enqueue(t, 10)
	pub := NewJetStreamPublisher(testNATS.JS)

	crashed := NewRelay(testPool, &crashingPublisher{next: pub, before: 4}, discard, Options{})
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("expected the relay to crash")
			}
		}()
		_, _ = crashed.RelayBatch(t.Context())
	}()

	if got := unpublished(t); got != 10 {
		t.Fatalf("after crash: %d unpublished, want 10 (nothing may be marked)", got)
	}
	if got := len(streamEventIDs(t)); got != 4 {
		t.Fatalf("after crash: %d in stream, want the 4 published before dying", got)
	}

	restarted := NewRelay(testPool, pub, discard, Options{})
	n, err := restarted.RelayBatch(t.Context())
	if err != nil || n != 10 {
		t.Fatalf("restart RelayBatch = %d, %v; want 10, nil", n, err)
	}
	if got := unpublished(t); got != 0 {
		t.Fatalf("after restart: %d unpublished, want 0", got)
	}
	got := streamEventIDs(t)
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("stream after restart (want each event once, in order):\n got %v\nwant %v", got, want)
	}
}

// failingPublisher fails after `before` successful publishes.
type failingPublisher struct {
	next   Publisher
	before int
	sent   int
}

func (p *failingPublisher) Publish(ctx context.Context, m Message) error {
	if p.sent == p.before {
		return errors.New("broker unavailable")
	}
	p.sent++
	return p.next.Publish(ctx, m)
}

func TestRelay_PublishErrorMidBatch_KeepsProgress(t *testing.T) {
	reset(t)
	enqueue(t, 10)
	pub := NewJetStreamPublisher(testNATS.JS)

	n, err := NewRelay(testPool, &failingPublisher{next: pub, before: 3}, discard, Options{}).RelayBatch(t.Context())
	if err == nil || n != 3 {
		t.Fatalf("RelayBatch = %d, %v; want 3 and an error", n, err)
	}
	if got := unpublished(t); got != 7 {
		t.Fatalf("%d unpublished, want 7", got)
	}
	if n, err := NewRelay(testPool, pub, discard, Options{}).RelayBatch(t.Context()); err != nil || n != 7 {
		t.Fatalf("second RelayBatch = %d, %v; want 7", n, err)
	}
	if got := len(streamEventIDs(t)); got != 10 {
		t.Fatalf("%d in stream, want 10", got)
	}
}

// countingPublisher records how often each outbox row is published.
type countingPublisher struct {
	mu    sync.Mutex
	count map[int64]int
}

func (p *countingPublisher) Publish(_ context.Context, m Message) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.count[m.ID]++
	time.Sleep(time.Millisecond) // keep batches overlapping in time
	return nil
}

// TestRelay_ConcurrentRelays_EachRowOnce: three relays draining the same
// outbox never publish a row twice, thanks to FOR UPDATE SKIP LOCKED.
func TestRelay_ConcurrentRelays_EachRowOnce(t *testing.T) {
	reset(t)
	enqueue(t, 300)
	pub := &countingPublisher{count: map[int64]int{}}

	var wg sync.WaitGroup
	for range 3 {
		wg.Go(func() {
			r := NewRelay(testPool, pub, discard, Options{BatchSize: 20})
			for {
				n, err := r.RelayBatch(t.Context())
				if err != nil {
					t.Error(err)
					return
				}
				if n == 0 {
					return
				}
			}
		})
	}
	wg.Wait()

	if len(pub.count) != 300 {
		t.Fatalf("%d distinct rows published, want 300", len(pub.count))
	}
	for id, c := range pub.count {
		if c != 1 {
			t.Fatalf("row %d published %d times", id, c)
		}
	}
}

// TestRelay_Run_WakesOnNotify: with polling effectively off, a committed event
// still reaches the stream promptly via LISTEN/NOTIFY.
func TestRelay_Run_WakesOnNotify(t *testing.T) {
	reset(t)
	ctx, cancel := context.WithCancel(t.Context())
	relay := NewRelay(testPool, NewJetStreamPublisher(testNATS.JS), discard, Options{PollInterval: time.Hour})
	done := make(chan error, 1)
	go func() { done <- relay.Run(ctx) }()

	time.Sleep(300 * time.Millisecond) // let the listener subscribe
	want := enqueue(t, 1)

	deadline := time.Now().Add(3 * time.Second)
	for len(streamEventIDs(t)) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("event not relayed within 3s; NOTIFY wake-up not working")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if got := streamEventIDs(t); got[0] != want[0] {
		t.Fatalf("relayed %v, want %v", got, want)
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run() = %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Run did not stop after cancel")
	}
}

func TestPurge_DeletesOnlyOldPublishedAndOldInbox(t *testing.T) {
	reset(t) // marks every existing row published now: recent, so kept
	enqueue(t, 3)
	ctx := t.Context()
	_, err := testPool.Exec(ctx, `
		WITH ids AS (SELECT id FROM outbox ORDER BY id DESC LIMIT 3)
		UPDATE outbox SET published_at = CASE
		    WHEN id = (SELECT max(id) FROM ids) THEN NULL                  -- unpublished: never purged
		    WHEN id = (SELECT min(id) FROM ids) THEN now() - interval '8 days'
		    ELSE now() - interval '1 day' END
		WHERE id IN (SELECT id FROM ids);
		INSERT INTO inbox (consumer, message_id, processed_at) VALUES
		  ('purge-test', 'old', now() - interval '15 days'),
		  ('purge-test', 'recent', now() - interval '1 day');`)
	if err != nil {
		t.Fatal(err)
	}
	before := countRows(t, `SELECT count(*) FROM outbox`)

	outboxN, inboxN, err := Purge(ctx, sqlc.New(testPool))
	if err != nil || outboxN != 1 || inboxN != 1 {
		t.Fatalf("Purge = %d, %d, %v; want 1 and 1", outboxN, inboxN, err)
	}
	if after := countRows(t, `SELECT count(*) FROM outbox`); after != before-1 {
		t.Fatalf("outbox rows %d → %d, want one fewer", before, after)
	}
	if unpublished(t) != 1 {
		t.Fatal("the unpublished row must survive")
	}
	if got := countRows(t, `SELECT count(*) FROM inbox WHERE consumer = 'purge-test'`); got != 1 {
		t.Fatalf("%d inbox rows left, want the recent one", got)
	}
}

func countRows(t *testing.T, query string) int64 {
	t.Helper()
	var n int64
	if err := testPool.QueryRow(t.Context(), query).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestBacklogCollector(t *testing.T) {
	reset(t)
	c := NewBacklogCollector(testPool)
	if err := testutil.CollectAndCompare(c, strings.NewReader(`
# HELP slotd_outbox_unpublished Outbox rows not yet published.
# TYPE slotd_outbox_unpublished gauge
slotd_outbox_unpublished 0
`), "slotd_outbox_unpublished"); err != nil {
		t.Fatal(err)
	}

	enqueue(t, 3)
	if _, err := testPool.Exec(t.Context(), `UPDATE outbox SET created_at = now() - interval '90 seconds' WHERE published_at IS NULL`); err != nil {
		t.Fatal(err)
	}
	if err := testutil.CollectAndCompare(c, strings.NewReader(`
# HELP slotd_outbox_unpublished Outbox rows not yet published.
# TYPE slotd_outbox_unpublished gauge
slotd_outbox_unpublished 3
`), "slotd_outbox_unpublished"); err != nil {
		t.Fatal(err)
	}
	reg := prometheus.NewPedanticRegistry()
	reg.MustRegister(c)
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, mf := range mfs {
		if mf.GetName() == "slotd_outbox_lag_seconds" {
			if lag := mf.GetMetric()[0].GetGauge().GetValue(); lag < 90 || lag > 120 {
				t.Fatalf("lag = %v, want about 90s", lag)
			}
			return
		}
	}
	t.Fatal("no slotd_outbox_lag_seconds")
}
