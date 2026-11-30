//go:build integration

package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/trinhtran-it/slotd/internal/booking"
	"github.com/trinhtran-it/slotd/internal/idempotency"
	"github.com/trinhtran-it/slotd/internal/platform/db/dbtest"
)

var testPool *pgxpool.Pool

func TestMain(m *testing.M) {
	tdb, err := dbtest.Start(context.Background())
	if err != nil {
		fmt.Fprintln(os.Stderr, "integration setup:", err)
		os.Exit(1)
	}
	testPool = tdb.Pool
	code := m.Run()
	tdb.Close()
	os.Exit(code)
}

// client talks to a real server backed by the real test database.
type client struct {
	t   *testing.T
	url string
}

type response struct {
	status int
	header http.Header
	body   []byte
}

func newClient(t *testing.T) *client {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	svc := booking.NewService(booking.NewPostgresStore(testPool), 10*time.Minute)
	srv := httptest.NewServer(NewHandler(svc, testPool, idempotency.NewPostgresStore(testPool), logger))
	t.Cleanup(srv.Close)
	return &client{t: t, url: srv.URL}
}

// send issues a request. key "" sends no Idempotency-Key.
func (c *client) send(method, path, key string, body any) response {
	c.t.Helper()
	var buf bytes.Buffer
	if body != nil {
		if err := json.NewEncoder(&buf).Encode(body); err != nil {
			c.t.Fatal(err)
		}
	}
	req, err := http.NewRequestWithContext(c.t.Context(), method, c.url+path, &buf)
	if err != nil {
		c.t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	if key != "" {
		req.Header.Set(idempotency.HeaderKey, key)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		c.t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		c.t.Fatal(err)
	}
	return response{status: resp.StatusCode, header: resp.Header, body: raw}
}

// call sends with a fresh key, asserts the status and decodes into out.
func (c *client) call(method, path string, body any, wantStatus int, out any) {
	c.t.Helper()
	r := c.send(method, path, uuid.NewString(), body)
	if r.status != wantStatus {
		c.t.Fatalf("%s %s = %d, want %d; body %s", method, path, r.status, wantStatus, r.body)
	}
	if out != nil {
		if err := json.Unmarshal(r.body, out); err != nil {
			c.t.Fatalf("decode %s: %v", r.body, err)
		}
	}
}

func problemCodeOf(t *testing.T, r response) string {
	t.Helper()
	var p struct{ Code string }
	if err := json.Unmarshal(r.body, &p); err != nil {
		t.Fatalf("not a problem: %s", r.body)
	}
	return p.Code
}

// openProvider creates a provider available around the clock.
func (c *client) openProvider() Provider {
	c.t.Helper()
	var p Provider
	c.call("POST", "/v1/providers", map[string]string{"name": "Open", "timezone": "UTC"}, 201, &p)
	rules := make([]map[string]string, 0, 7)
	for _, d := range []string{"monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday"} {
		rules = append(rules, map[string]string{"weekday": d, "start": "00:00", "end": "24:00"})
	}
	c.call("PUT", "/v1/providers/"+p.Id.String()+"/availability", map[string]any{"rules": rules}, 200, nil)
	return p
}

var futureSlot = time.Date(2030, 3, 4, 10, 0, 0, 0, time.UTC)

func holdBody(providerID uuid.UUID, start time.Time) map[string]any {
	return map[string]any{"provider_id": providerID, "customer_id": uuid.New(), "start": start, "duration": 60}
}

// TestAPI_ProviderSlotsHold walks the acceptance flow over real HTTP and a real
// database: create provider → set availability → list slots → hold → the held
// slot disappears and a second hold conflicts.
func TestAPI_ProviderSlotsHold(t *testing.T) {
	c := newClient(t)

	var p Provider
	c.call("POST", "/v1/providers", map[string]string{"name": "Dr. Example", "timezone": "Europe/Berlin"}, 201, &p)
	rules := map[string]any{"rules": []map[string]string{{"weekday": "monday", "start": "09:00", "end": "12:00"}}}
	c.call("PUT", "/v1/providers/"+p.Id.String()+"/availability", rules, 200, nil)

	// Next Monday at least a week out, in Berlin local time.
	berlin, _ := time.LoadLocation("Europe/Berlin")
	day := time.Now().In(berlin).AddDate(0, 0, 7)
	for day.Weekday() != time.Monday {
		day = day.AddDate(0, 0, 1)
	}
	from := time.Date(day.Year(), day.Month(), day.Day(), 0, 0, 0, 0, berlin)
	q := url.Values{
		"from":     {from.Format(time.RFC3339)},
		"to":       {from.AddDate(0, 0, 1).Format(time.RFC3339)},
		"duration": {"60"},
	}
	slotsPath := "/v1/providers/" + p.Id.String() + "/slots?" + q.Encode()

	var before SlotList
	c.call("GET", slotsPath, nil, 200, &before)
	if len(before.Slots) != 3 {
		t.Fatalf("want 3 one-hour slots in 09:00-12:00, got %+v", before.Slots)
	}
	if got := before.Slots[0].Start.In(berlin).Format("15:04"); got != "09:00" {
		t.Fatalf("first slot starts %s Berlin time, want 09:00", got)
	}

	body := holdBody(p.Id, before.Slots[1].Start)
	var b Booking
	c.call("POST", "/v1/bookings", body, 201, &b)
	if b.Status != "held" || !b.Start.Equal(before.Slots[1].Start) || b.HoldExpiresAt == nil {
		t.Fatalf("booking = %+v", b)
	}

	var after SlotList
	c.call("GET", slotsPath, nil, 200, &after)
	if len(after.Slots) != 2 {
		t.Fatalf("held slot still listed: %+v", after.Slots)
	}

	body["customer_id"] = uuid.New()
	r := c.send("POST", "/v1/bookings", uuid.NewString(), body)
	if r.status != 409 || problemCodeOf(t, r) != "slot_taken" {
		t.Fatalf("second hold = %d %s, want 409 slot_taken", r.status, r.body)
	}

	var got Booking
	c.call("GET", "/v1/bookings/"+b.Id.String(), nil, 200, &got)
	if got.Id != b.Id {
		t.Fatalf("GET booking = %+v", got)
	}
	c.call("GET", "/readyz", nil, 200, nil)
}

func TestAPI_ConfirmCancelLifecycle(t *testing.T) {
	c := newClient(t)
	p := c.openProvider()

	var b Booking
	c.call("POST", "/v1/bookings", holdBody(p.Id, futureSlot), 201, &b)
	id := b.Id.String()

	var confirmed Booking
	c.call("POST", "/v1/bookings/"+id+"/confirm", nil, 200, &confirmed)
	if confirmed.Status != "confirmed" {
		t.Fatalf("status = %s, want confirmed", confirmed.Status)
	}
	r := c.send("POST", "/v1/bookings/"+id+"/confirm", uuid.NewString(), nil)
	if r.status != 409 || problemCodeOf(t, r) != "invalid_transition" {
		t.Fatalf("confirm twice = %d %s, want 409 invalid_transition", r.status, r.body)
	}

	var cancelled Booking
	c.call("POST", "/v1/bookings/"+id+"/cancel", nil, 200, &cancelled)
	if cancelled.Status != "cancelled" {
		t.Fatalf("status = %s, want cancelled", cancelled.Status)
	}
	// The slot is free again.
	c.call("POST", "/v1/bookings", holdBody(p.Id, futureSlot), 201, nil)

	r = c.send("POST", "/v1/bookings/"+uuid.NewString()+"/confirm", uuid.NewString(), nil)
	if r.status != 404 {
		t.Fatalf("confirm unknown = %d, want 404", r.status)
	}
}

func TestAPI_ConfirmLapsedHold(t *testing.T) {
	c := newClient(t)
	p := c.openProvider()
	var b Booking
	c.call("POST", "/v1/bookings", holdBody(p.Id, futureSlot), 201, &b)
	if _, err := testPool.Exec(t.Context(), `UPDATE bookings SET hold_expires_at = now() - interval '1 second' WHERE id = $1`, b.Id); err != nil {
		t.Fatal(err)
	}
	r := c.send("POST", "/v1/bookings/"+b.Id.String()+"/confirm", uuid.NewString(), nil)
	if r.status != 409 || problemCodeOf(t, r) != "hold_expired" {
		t.Fatalf("confirm lapsed = %d %s, want 409 hold_expired", r.status, r.body)
	}
}

func TestAPI_Idempotency(t *testing.T) {
	c := newClient(t)
	p := c.openProvider()
	countBookings := func() int {
		var n int
		if err := testPool.QueryRow(t.Context(), `SELECT count(*) FROM bookings WHERE provider_id = $1`, p.Id).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}

	key := uuid.NewString()
	body := holdBody(p.Id, futureSlot)
	first := c.send("POST", "/v1/bookings", key, body)
	retry := c.send("POST", "/v1/bookings", key, body)

	if first.status != 201 || retry.status != 201 {
		t.Fatalf("statuses = %d, %d; want 201, 201", first.status, retry.status)
	}
	if !bytes.Equal(first.body, retry.body) || retry.header.Get("Location") != first.header.Get("Location") {
		t.Fatalf("replay differs:\n%s\n%s", first.body, retry.body)
	}
	if retry.header.Get(idempotency.HeaderReplayed) != "true" {
		t.Fatal("replay missing Idempotent-Replayed header")
	}
	if n := countBookings(); n != 1 {
		t.Fatalf("%d bookings after retry, want 1", n)
	}

	// Same key, different request.
	other := holdBody(p.Id, futureSlot.Add(2*time.Hour))
	if r := c.send("POST", "/v1/bookings", key, other); r.status != 422 || problemCodeOf(t, r) != "idempotency_key_reused" {
		t.Fatalf("reused key = %d %s, want 422 idempotency_key_reused", r.status, r.body)
	}

	// Required header missing.
	if r := c.send("POST", "/v1/bookings", "", other); r.status != 400 {
		t.Fatalf("missing key = %d, want 400", r.status)
	}

	// A conflict (4xx) is stored too: retrying returns the same 409, not a new attempt.
	conflictKey := uuid.NewString()
	clash := holdBody(p.Id, futureSlot)
	r1 := c.send("POST", "/v1/bookings", conflictKey, clash)
	r2 := c.send("POST", "/v1/bookings", conflictKey, clash)
	if r1.status != 409 || r2.status != 409 || r2.header.Get(idempotency.HeaderReplayed) != "true" {
		t.Fatalf("conflict replay = %d, %d (replayed=%q)", r1.status, r2.status, r2.header.Get(idempotency.HeaderReplayed))
	}
}

// TestAPI_Idempotency_ConcurrentSameKey fires one request 50 times at once with
// the same key: exactly one executes; the others get 409 in progress or the replay.
func TestAPI_Idempotency_ConcurrentSameKey(t *testing.T) {
	c := newClient(t)
	p := c.openProvider()
	key, body := uuid.NewString(), holdBody(p.Id, futureSlot)

	const n = 50
	start := make(chan struct{})
	results := make([]response, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			<-start
			results[i] = c.send("POST", "/v1/bookings", key, body)
		})
	}
	close(start)
	wg.Wait()

	var created, replayed, inProgress int
	ids := map[string]bool{}
	for _, r := range results {
		switch {
		case r.status == 201 && r.header.Get(idempotency.HeaderReplayed) == "true":
			replayed++
		case r.status == 201:
			created++
		case r.status == 409 && problemCodeOf(t, r) == "idempotency_in_progress":
			inProgress++
		default:
			t.Fatalf("unexpected response %d %s", r.status, r.body)
		}
		if r.status == 201 {
			var b Booking
			_ = json.Unmarshal(r.body, &b)
			ids[b.Id.String()] = true
		}
	}
	if created != 1 || len(ids) != 1 {
		t.Fatalf("created=%d distinct ids=%d (replayed=%d in_progress=%d); want exactly one execution",
			created, len(ids), replayed, inProgress)
	}
	var rows int
	if err := testPool.QueryRow(t.Context(), `SELECT count(*) FROM bookings WHERE provider_id = $1`, p.Id).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if rows != 1 {
		t.Fatalf("%d bookings persisted, want 1", rows)
	}
}
