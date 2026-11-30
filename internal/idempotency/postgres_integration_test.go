//go:build integration

package idempotency

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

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

func TestPostgresStore_Lifecycle(t *testing.T) {
	t.Parallel()
	s := NewPostgresStore(testPool)
	ctx := t.Context()
	key, hash := uuid.NewString(), []byte("hash-1")

	if ok, err := s.Acquire(ctx, key, hash, DefaultLease); !ok || err != nil {
		t.Fatalf("first Acquire = %v, %v; want true", ok, err)
	}
	if ok, err := s.Acquire(ctx, key, hash, DefaultLease); ok || err != nil {
		t.Fatalf("second Acquire = %v, %v; want false (in progress, lease fresh)", ok, err)
	}
	rec, err := s.Get(ctx, key)
	if err != nil || rec.Status != StatusInProgress {
		t.Fatalf("Get = %+v, %v", rec, err)
	}

	resp := Response{Code: 201, Header: map[string]string{"Location": "/x"}, Body: []byte(`{"id":1}`)}
	if err = s.Complete(ctx, key, resp); err != nil {
		t.Fatal(err)
	}
	rec, err = s.Get(ctx, key)
	if err != nil || rec.Status != StatusCompleted || rec.Response.Code != 201 ||
		rec.Response.Header["Location"] != "/x" || string(rec.Response.Body) != `{"id":1}` {
		t.Fatalf("Get after Complete = %+v, %v", rec, err)
	}

	if err := s.Release(ctx, key); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Get(ctx, key); err != nil {
		t.Fatalf("Release must not delete a completed key: %v", err)
	}
	if _, err := s.Get(ctx, uuid.NewString()); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get(unknown) = %v, want ErrNotFound", err)
	}
}

func TestPostgresStore_LeaseTakeover(t *testing.T) {
	t.Parallel()
	s := NewPostgresStore(testPool)
	ctx := t.Context()
	key := uuid.NewString()

	if ok, _ := s.Acquire(ctx, key, []byte("h"), DefaultLease); !ok {
		t.Fatal("setup acquire failed")
	}
	if _, err := testPool.Exec(ctx, `UPDATE idempotency_keys SET locked_at = now() - interval '1 hour' WHERE key = $1`, key); err != nil {
		t.Fatal(err)
	}
	if ok, _ := s.Acquire(ctx, key, []byte("other"), DefaultLease); ok {
		t.Fatal("stale key taken over by a different request")
	}
	if ok, _ := s.Acquire(ctx, key, []byte("h"), DefaultLease); !ok {
		t.Fatal("stale key not taken over by the same request")
	}
	if ok, _ := s.Acquire(ctx, key, []byte("h"), DefaultLease); ok {
		t.Fatal("takeover must renew the lease")
	}
}

func TestPostgresStore_ConcurrentAcquire_ExactlyOneOwner(t *testing.T) {
	t.Parallel()
	s := NewPostgresStore(testPool)
	key := uuid.NewString()

	const n = 100
	start := make(chan struct{})
	var owners atomic.Int64
	var wg sync.WaitGroup
	for range n {
		wg.Go(func() {
			<-start
			ok, err := s.Acquire(t.Context(), key, []byte("h"), time.Minute)
			if err != nil {
				t.Errorf("Acquire: %v", err)
			}
			if ok {
				owners.Add(1)
			}
		})
	}
	close(start)
	wg.Wait()
	if owners.Load() != 1 {
		t.Fatalf("owners = %d, want exactly 1", owners.Load())
	}
}

func TestPostgresStore_Purge(t *testing.T) {
	// Not parallel: Purge deletes every expired key in the table.
	s := NewPostgresStore(testPool)
	ctx := t.Context()
	old, fresh := uuid.NewString(), uuid.NewString()
	for _, k := range []string{old, fresh} {
		if ok, err := s.Acquire(ctx, k, []byte("h"), DefaultLease); !ok || err != nil {
			t.Fatalf("Acquire = %v, %v", ok, err)
		}
	}
	if _, err := testPool.Exec(ctx, `UPDATE idempotency_keys SET created_at = now() - interval '25 hours' WHERE key = $1`, old); err != nil {
		t.Fatal(err)
	}

	n, err := s.Purge(ctx)
	if err != nil || n < 1 {
		t.Fatalf("Purge = %d, %v", n, err)
	}
	if _, err := s.Get(ctx, old); !errors.Is(err, ErrNotFound) {
		t.Fatalf("key older than 24h: Get = %v, want ErrNotFound", err)
	}
	if _, err := s.Get(ctx, fresh); err != nil {
		t.Fatalf("fresh key: Get = %v, want kept", err)
	}
}
