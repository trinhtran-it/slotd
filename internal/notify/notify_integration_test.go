//go:build integration

package notify

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/trinhtran-it/slotd/internal/availability"
	"github.com/trinhtran-it/slotd/internal/booking"
	"github.com/trinhtran-it/slotd/internal/events"
	"github.com/trinhtran-it/slotd/internal/outbox"
	"github.com/trinhtran-it/slotd/internal/platform/db/dbtest"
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

var discard = slog.New(slog.NewTextHandler(io.Discard, nil))

// recordingSender counts sends per event and can fail the first `failures` attempts.
type recordingSender struct {
	mu       sync.Mutex
	sent     map[uuid.UUID]int
	attempts int
	failures int // attempts that fail before sends succeed; -1 = always fail
}

func newSender(failures int) *recordingSender {
	return &recordingSender{sent: map[uuid.UUID]int{}, failures: failures}
}

func (s *recordingSender) Send(_ context.Context, n Notification) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.attempts++
	if s.failures < 0 || s.attempts <= s.failures {
		return errors.New("smtp unavailable")
	}
	s.sent[n.EventID]++
	return nil
}

func (s *recordingSender) snapshot() (sent map[uuid.UUID]int, attempts int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[uuid.UUID]int, len(s.sent))
	for k, v := range s.sent {
		out[k] = v
	}
	return out, s.attempts
}

// startConsumer runs a consumer with a unique durable name and fast retries.
// Tests share one stream, so each test purges it first and runs alone.
func startConsumer(t *testing.T, sender Sender, maxDeliver int) {
	t.Helper()
	if err := testNATS.Reset(t.Context()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	c := NewConsumer(testPool, testNATS.JS, sender, discard, Options{
		Name:       "test-" + uuid.NewString()[:8],
		MaxDeliver: maxDeliver,
		Backoff:    []time.Duration{20 * time.Millisecond},
		AckWait:    2 * time.Second,
	})
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("consumer Run: %v", err)
		}
	})
}

func heldEvent(t *testing.T) events.Envelope {
	t.Helper()
	env, err := events.New(events.TypeBookingHeld, time.Now(), events.Booking{
		BookingID: uuid.New(), CustomerID: uuid.New(), Status: "held",
		Start: time.Now().Add(time.Hour), End: time.Now().Add(2 * time.Hour),
	})
	if err != nil {
		t.Fatal(err)
	}
	return env
}

// publish sends raw data with an explicit Nats-Msg-Id.
func publish(t *testing.T, subject string, data []byte, msgID string) {
	t.Helper()
	msg := &nats.Msg{Subject: subject, Data: data, Header: nats.Header{}}
	msg.Header.Set(jetstream.MsgIDHeader, msgID)
	ack, err := testNATS.JS.PublishMsg(t.Context(), msg)
	if err != nil {
		t.Fatal(err)
	}
	if ack.Duplicate {
		t.Fatalf("publish %s was deduplicated by the broker; the test needs a real second delivery", msgID)
	}
}

func publishEvent(t *testing.T, env events.Envelope, msgID string) {
	t.Helper()
	publish(t, env.Subject(), mustJSON(t, env), msgID)
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestConsumer_SameMessageTwice_SideEffectOnce delivers one event twice as two
// distinct stream messages (different Nats-Msg-Id, so the broker cannot
// deduplicate, like a relay re-publish after the duplicate window). The inbox
// makes the second a no-op: one email.
func TestConsumer_SameMessageTwice_SideEffectOnce(t *testing.T) {
	sender := newSender(0)
	startConsumer(t, sender, 5)
	env := heldEvent(t)

	publishEvent(t, env, "relay-1")
	publishEvent(t, env, "relay-1-republished")

	eventually(t, "both deliveries processed", func() bool { return inboxCount(t, env.ID) == 1 && streamPending(t) == 0 })
	time.Sleep(200 * time.Millisecond) // give a wrongly repeated send time to show up
	sent, attempts := sender.snapshot()
	if sent[env.ID] != 1 || attempts != 1 {
		t.Fatalf("sent=%d attempts=%d, want exactly one send", sent[env.ID], attempts)
	}
}

func TestConsumer_TransientFailure_RetriesThenSendsOnce(t *testing.T) {
	sender := newSender(2) // first two attempts fail
	startConsumer(t, sender, 5)
	env := heldEvent(t)
	publishEvent(t, env, uuid.NewString())

	eventually(t, "successful send", func() bool { s, _ := sender.snapshot(); return s[env.ID] == 1 })
	_, attempts := sender.snapshot()
	if attempts != 3 {
		t.Fatalf("attempts = %d, want 3 (2 failures + 1 success)", attempts)
	}
	if got := inboxCount(t, env.ID); got != 1 {
		t.Fatalf("inbox rows = %d, want 1 (failed attempts must roll back)", got)
	}
}

func TestConsumer_ExhaustedRetries_GoToDLQ(t *testing.T) {
	sender := newSender(-1) // always fails
	startConsumer(t, sender, 3)
	env := heldEvent(t)
	publishEvent(t, env, uuid.NewString())

	msg := waitDLQ(t)
	if msg.Subject != natsx.DLQPrefix+"booking.held.v1" {
		t.Fatalf("DLQ subject = %q", msg.Subject)
	}
	if msg.Header.Get(HeaderDLQDeliveries) != "3" || msg.Header.Get(HeaderDLQError) == "" ||
		msg.Header.Get(HeaderDLQSubject) != "booking.held.v1" {
		t.Fatalf("DLQ headers = %v", msg.Header)
	}
	if string(msg.Data) != string(mustJSON(t, env)) {
		t.Fatal("DLQ payload differs from the original event")
	}
	if _, attempts := sender.snapshot(); attempts != 3 {
		t.Fatalf("attempts = %d, want MaxDeliver = 3", attempts)
	}
	if got := inboxCount(t, env.ID); got != 0 {
		t.Fatalf("inbox rows = %d, want 0 for a never-processed event", got)
	}
}

func TestConsumer_PoisonMessage_DeadLetteredImmediately(t *testing.T) {
	sender := newSender(0)
	startConsumer(t, sender, 5)
	publish(t, "booking.held.v1", []byte("not json"), uuid.NewString())

	msg := waitDLQ(t)
	if msg.Header.Get(HeaderDLQDeliveries) != "1" {
		t.Fatalf("poison message retried %s times; it should be dead-lettered on first delivery", msg.Header.Get(HeaderDLQDeliveries))
	}
	if _, attempts := sender.snapshot(); attempts != 0 {
		t.Fatal("sender called for a malformed message")
	}
}

// TestEndToEnd_HoldToNotification: service.Hold writes the booking and its
// event atomically; the relay publishes it; the consumer notifies the customer.
func TestEndToEnd_HoldToNotification(t *testing.T) {
	sender := newSender(0)
	startConsumer(t, sender, 5)
	if _, err := testPool.Exec(t.Context(), `UPDATE outbox SET published_at = now() WHERE published_at IS NULL`); err != nil {
		t.Fatal(err)
	}

	relayCtx, stopRelay := context.WithCancel(t.Context())
	relay := outbox.NewRelay(testPool, outbox.NewJetStreamPublisher(testNATS.JS), discard, outbox.Options{})
	relayDone := make(chan error, 1)
	go func() { relayDone <- relay.Run(relayCtx) }()
	t.Cleanup(func() {
		stopRelay()
		if err := <-relayDone; err != nil {
			t.Errorf("relay Run: %v", err)
		}
	})

	svc := booking.NewService(booking.NewPostgresStore(testPool), 10*time.Minute)
	p, err := svc.CreateProvider(t.Context(), "E2E", "UTC")
	if err != nil {
		t.Fatal(err)
	}
	rules := []availability.Rule{}
	for wd := time.Sunday; wd <= time.Saturday; wd++ {
		rules = append(rules, availability.Rule{Weekday: wd, Start: 0, End: availability.EndOfDay})
	}
	if _, err = svc.SetAvailability(t.Context(), p.ID, rules); err != nil {
		t.Fatal(err)
	}
	b, err := svc.Hold(t.Context(), booking.HoldRequest{
		ProviderID: p.ID, CustomerID: uuid.New(), Start: time.Date(2030, 5, 6, 10, 0, 0, 0, time.UTC), Duration: time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = svc.Confirm(t.Context(), b.ID); err != nil {
		t.Fatal(err)
	}

	eventually(t, "held and confirmed notifications", func() bool { s, _ := sender.snapshot(); return len(s) == 2 })
	var types []string
	rows, err := testPool.Query(t.Context(), `SELECT payload->>'type' FROM outbox WHERE aggregate_id = $1 ORDER BY id`, b.ID)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var typ string
		if err := rows.Scan(&typ); err != nil {
			t.Fatal(err)
		}
		types = append(types, typ)
	}
	if fmt.Sprint(types) != "[booking.held booking.confirmed]" {
		t.Fatalf("outbox events = %v", types)
	}
}

func mustJSON(t *testing.T, v any) []byte {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func inboxCount(t *testing.T, eventID uuid.UUID) int {
	t.Helper()
	var n int
	if err := testPool.QueryRow(t.Context(), `SELECT count(*) FROM inbox WHERE message_id = $1`, eventID.String()).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// streamPending reports messages not yet acknowledged by any consumer on the stream.
func streamPending(t *testing.T) int {
	t.Helper()
	st, err := testNATS.JS.Stream(t.Context(), natsx.StreamBookings)
	if err != nil {
		t.Fatal(err)
	}
	pending := 0
	lister := st.ListConsumers(t.Context())
	for info := range lister.Info() {
		pending += info.NumAckPending + int(info.NumPending) //nolint:gosec // small test counts
	}
	return pending
}

func waitDLQ(t *testing.T) *jetstream.RawStreamMsg {
	t.Helper()
	st, err := testNATS.JS.Stream(t.Context(), natsx.StreamDLQ)
	if err != nil {
		t.Fatal(err)
	}
	var msg *jetstream.RawStreamMsg
	eventually(t, "message in DLQ", func() bool {
		info, err := st.Info(t.Context())
		if err != nil || info.State.Msgs == 0 {
			return false
		}
		msg, err = st.GetMsg(t.Context(), info.State.FirstSeq)
		return err == nil
	})
	return msg
}
