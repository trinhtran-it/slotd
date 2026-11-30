package idempotency

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// memStore is an in-memory Store with the same semantics as PostgresStore.
type memStore struct {
	mu   sync.Mutex
	recs map[string]*Record
	lock map[string]time.Time
	now  func() time.Time
}

func newMemStore() *memStore {
	return &memStore{recs: map[string]*Record{}, lock: map[string]time.Time{}, now: time.Now}
}

func (m *memStore) Acquire(_ context.Context, key string, hash []byte, lease time.Duration) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	rec, ok := m.recs[key]
	if !ok {
		m.recs[key] = &Record{Key: key, RequestHash: hash, Status: StatusInProgress}
		m.lock[key] = m.now()
		return true, nil
	}
	if rec.Status == StatusInProgress && bytes.Equal(rec.RequestHash, hash) && m.lock[key].Before(m.now().Add(-lease)) {
		m.lock[key] = m.now()
		return true, nil
	}
	return false, nil
}

func (m *memStore) Get(_ context.Context, key string) (Record, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	rec, ok := m.recs[key]
	if !ok {
		return Record{}, ErrNotFound
	}
	return *rec, nil
}

func (m *memStore) Complete(_ context.Context, key string, resp Response) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.recs[key].Status, m.recs[key].Response = StatusCompleted, resp
	return nil
}

func (m *memStore) Release(_ context.Context, key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if rec, ok := m.recs[key]; ok && rec.Status == StatusInProgress {
		delete(m.recs, key)
	}
	return nil
}

// countingHandler creates a "booking" per call and reports how often it ran.
type countingHandler struct {
	calls  atomic.Int64
	status int
}

func (h *countingHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	n := h.calls.Add(1)
	body, _ := io.ReadAll(r.Body) // the middleware must hand the body on intact
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Location", "/v1/bookings/"+string(rune('0'+n)))
	w.Header().Set("X-Not-Replayed", "x")
	status := h.status
	if status == 0 {
		status = http.StatusCreated
	}
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{"call": n, "echo": string(body)})
}

func newMW(store Store, h http.Handler) http.Handler {
	return Middleware(store, DefaultLease, slog.New(slog.NewTextHandler(io.Discard, nil)))(h)
}

func send(h http.Handler, method, key, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, "/v1/bookings", strings.NewReader(body))
	if key != "" {
		req.Header.Set(HeaderKey, key)
	}
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	return rr
}

func problemCode(t *testing.T, rr *httptest.ResponseRecorder) string {
	t.Helper()
	var p struct{ Code string }
	if err := json.Unmarshal(rr.Body.Bytes(), &p); err != nil {
		t.Fatalf("not a problem body: %s", rr.Body)
	}
	return p.Code
}

func TestMiddleware_ReplaysCompletedResponse(t *testing.T) {
	h := &countingHandler{}
	mw := newMW(newMemStore(), h)

	first := send(mw, http.MethodPost, "k1", `{"a":1,"b":2}`)
	// Same request, different key order and whitespace: still a replay.
	second := send(mw, http.MethodPost, "k1", "{ \"b\": 2,\n \"a\": 1 }")

	if h.calls.Load() != 1 {
		t.Fatalf("handler ran %d times, want 1", h.calls.Load())
	}
	if second.Code != first.Code || second.Body.String() != first.Body.String() {
		t.Fatalf("replay differs:\nfirst  %d %s\nsecond %d %s", first.Code, first.Body, second.Code, second.Body)
	}
	if second.Header().Get(HeaderReplayed) != "true" || first.Header().Get(HeaderReplayed) != "" {
		t.Fatal("Idempotent-Replayed must be set on replays only")
	}
	if second.Header().Get("Location") != first.Header().Get("Location") || second.Header().Get("Content-Type") != "application/json" {
		t.Fatalf("replayed headers = %v", second.Header())
	}
	if second.Header().Get("X-Not-Replayed") != "" {
		t.Fatal("non-allowlisted header replayed")
	}
	if !strings.Contains(first.Body.String(), `\"a\":1`) {
		t.Fatalf("handler did not receive the body: %s", first.Body)
	}
}

func TestMiddleware_KeyReusedForDifferentRequest(t *testing.T) {
	h := &countingHandler{}
	mw := newMW(newMemStore(), h)
	send(mw, http.MethodPost, "k1", `{"a":1}`)

	rr := send(mw, http.MethodPost, "k1", `{"a":2}`)
	if rr.Code != http.StatusUnprocessableEntity || problemCode(t, rr) != "idempotency_key_reused" {
		t.Fatalf("got %d %s, want 422 idempotency_key_reused", rr.Code, rr.Body)
	}
	if h.calls.Load() != 1 {
		t.Fatalf("handler ran %d times, want 1", h.calls.Load())
	}
}

func TestMiddleware_InProgress(t *testing.T) {
	store := newMemStore()
	hash := RequestHash(http.MethodPost, "/v1/bookings", []byte(`{"a":1}`))
	if ok, _ := store.Acquire(t.Context(), "k1", hash, DefaultLease); !ok {
		t.Fatal("setup acquire failed")
	}
	h := &countingHandler{}

	rr := send(newMW(store, h), http.MethodPost, "k1", `{"a":1}`)
	if rr.Code != http.StatusConflict || problemCode(t, rr) != "idempotency_in_progress" {
		t.Fatalf("got %d %s, want 409 idempotency_in_progress", rr.Code, rr.Body)
	}
	if h.calls.Load() != 0 {
		t.Fatal("handler ran while key in progress")
	}
}

func TestMiddleware_StaleInProgressIsTakenOver(t *testing.T) {
	store := newMemStore()
	hash := RequestHash(http.MethodPost, "/v1/bookings", []byte(`{"a":1}`))
	_, _ = store.Acquire(t.Context(), "k1", hash, DefaultLease)
	store.now = func() time.Time { return time.Now().Add(DefaultLease + time.Second) } // owner crashed long ago
	h := &countingHandler{}

	rr := send(newMW(store, h), http.MethodPost, "k1", `{"a":1}`)
	if rr.Code != http.StatusCreated || h.calls.Load() != 1 {
		t.Fatalf("got %d after lease expiry, handler calls %d; want takeover", rr.Code, h.calls.Load())
	}
}

func TestMiddleware_ServerErrorReleasesKey(t *testing.T) {
	h := &countingHandler{status: http.StatusInternalServerError}
	store := newMemStore()
	mw := newMW(store, h)

	send(mw, http.MethodPost, "k1", `{}`)
	h.status = http.StatusCreated
	rr := send(mw, http.MethodPost, "k1", `{}`)

	if rr.Code != http.StatusCreated || h.calls.Load() != 2 {
		t.Fatalf("retry after 500: got %d, handler calls %d; want re-execution", rr.Code, h.calls.Load())
	}
}

func TestMiddleware_ClientErrorIsStored(t *testing.T) {
	h := &countingHandler{status: http.StatusConflict} // e.g. slot_taken
	mw := newMW(newMemStore(), h)
	send(mw, http.MethodPost, "k1", `{}`)
	rr := send(mw, http.MethodPost, "k1", `{}`)
	if rr.Code != http.StatusConflict || rr.Header().Get(HeaderReplayed) != "true" || h.calls.Load() != 1 {
		t.Fatalf("4xx should be replayed: got %d replayed=%q calls=%d", rr.Code, rr.Header().Get(HeaderReplayed), h.calls.Load())
	}
}

func TestMiddleware_PanicReleasesKey(t *testing.T) {
	store := newMemStore()
	mw := newMW(store, http.HandlerFunc(func(http.ResponseWriter, *http.Request) { panic("boom") }))

	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("panic was swallowed; it must reach the Recover middleware")
			}
		}()
		send(mw, http.MethodPost, "k1", `{}`)
	}()
	if _, err := store.Get(t.Context(), "k1"); err != ErrNotFound { //nolint:errorlint // sentinel from test fake
		t.Fatalf("key not released after panic: %v", err)
	}
}

func TestMiddleware_PassThroughAndValidation(t *testing.T) {
	tests := []struct {
		name, method, key string
		wantStatus        int
		wantCalls         int64
	}{
		{name: "no key passes through", method: http.MethodPost, key: "", wantStatus: 201, wantCalls: 1},
		{name: "GET ignores key", method: http.MethodGet, key: "k1", wantStatus: 201, wantCalls: 1},
		{name: "key with space rejected", method: http.MethodPost, key: "bad key", wantStatus: 400},
		{name: "overlong key rejected", method: http.MethodPost, key: strings.Repeat("k", 256), wantStatus: 400},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := &countingHandler{}
			rr := send(newMW(newMemStore(), h), tt.method, tt.key, `{}`)
			if rr.Code != tt.wantStatus || h.calls.Load() != tt.wantCalls {
				t.Fatalf("got %d with %d calls, want %d with %d", rr.Code, h.calls.Load(), tt.wantStatus, tt.wantCalls)
			}
		})
	}
}

func TestRequestHash(t *testing.T) {
	base := RequestHash("POST", "/v1/bookings", []byte(`{"a":1,"b":[1,2]}`))
	tests := []struct {
		name         string
		method, path string
		body         string
		same         bool
	}{
		{name: "key order and whitespace ignored", method: "POST", path: "/v1/bookings", body: "{\"b\": [1, 2], \"a\": 1}", same: true},
		{name: "value differs", method: "POST", path: "/v1/bookings", body: `{"a":2,"b":[1,2]}`},
		{name: "array order matters", method: "POST", path: "/v1/bookings", body: `{"a":1,"b":[2,1]}`},
		{name: "number precision kept", method: "POST", path: "/v1/bookings", body: `{"a":1.0,"b":[1,2]}`},
		{name: "path differs", method: "POST", path: "/v1/bookings/x/confirm", body: `{"a":1,"b":[1,2]}`},
		{name: "method differs", method: "PUT", path: "/v1/bookings", body: `{"a":1,"b":[1,2]}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := RequestHash(tt.method, tt.path, []byte(tt.body))
			if bytes.Equal(got, base) != tt.same {
				t.Fatalf("hash equal = %v, want %v", !tt.same, tt.same)
			}
		})
	}
}
