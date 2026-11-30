//go:build integration

package booking

// Benchmarks behind docs/adr/002-preventing-double-booking.md. Each strategy
// is a minimal, correct implementation of "hold [start, end) for a provider
// unless an overlapping hold exists", on its own tables so the strategies do
// not interfere. Run with:  make bench-locking

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

const benchSchema = `
CREATE TABLE IF NOT EXISTS bench_providers (
  id uuid PRIMARY KEY, version bigint NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS bench_plain (
  id bigserial PRIMARY KEY, provider_id uuid NOT NULL, during tstzrange NOT NULL);
CREATE INDEX IF NOT EXISTS bench_plain_overlap ON bench_plain USING gist (provider_id, during);
CREATE TABLE IF NOT EXISTS bench_excl (
  id bigserial PRIMARY KEY, provider_id uuid NOT NULL, during tstzrange NOT NULL,
  EXCLUDE USING gist (provider_id WITH =, during WITH &&));`

const overlapExists = `SELECT EXISTS (SELECT 1 FROM bench_plain
  WHERE provider_id = $1 AND during && tstzrange($2, $3, '[)'))`

const insertPlain = `INSERT INTO bench_plain (provider_id, during) VALUES ($1, tstzrange($2, $3, '[)'))`

// counters records retry work a strategy had to do.
type counters struct{ deadlocks, retries atomic.Int64 }

// holdFunc returns won=false when the range is taken.
type holdFunc func(ctx context.Context, pool *pgxpool.Pool, c *counters, provider uuid.UUID, start, end time.Time) (bool, error)

var strategies = []struct {
	name string
	hold holdFunc
}{
	{"ExclusionInsert", holdExclusionInsert},
	{"ExclusionOnConflict", holdExclusionOnConflict},
	{"SelectForUpdate", holdSelectForUpdate},
	{"AdvisoryLock", holdAdvisoryLock},
	{"OptimisticVersion", holdOptimistic},
}

// 1a. Exclusion constraint, plain INSERT, 23P01 = taken. Conflicting
// concurrent inserts can deadlock (40P01); the victim retries.
func holdExclusionInsert(ctx context.Context, pool *pgxpool.Pool, c *counters, p uuid.UUID, s, e time.Time) (bool, error) {
	for {
		_, err := pool.Exec(ctx, `INSERT INTO bench_excl (provider_id, during) VALUES ($1, tstzrange($2, $3, '[)'))`, p, s, e)
		switch code := pgCode(err); {
		case err == nil:
			return true, nil
		case code == "23P01":
			return false, nil
		case code == "40P01":
			c.deadlocks.Add(1)
		default:
			return false, err
		}
	}
}

// 1b. Exclusion constraint via INSERT ... ON CONFLICT DO NOTHING (production choice).
func holdExclusionOnConflict(ctx context.Context, pool *pgxpool.Pool, _ *counters, p uuid.UUID, s, e time.Time) (bool, error) {
	tag, err := pool.Exec(ctx, `INSERT INTO bench_excl (provider_id, during)
		VALUES ($1, tstzrange($2, $3, '[)')) ON CONFLICT DO NOTHING`, p, s, e)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

// 2. Pessimistic: lock the provider row, check, insert. Serializes all holds of
// one provider, overlapping or not.
func holdSelectForUpdate(ctx context.Context, pool *pgxpool.Pool, _ *counters, p uuid.UUID, s, e time.Time) (bool, error) {
	return checkThenInsert(ctx, pool, p, s, e, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `SELECT 1 FROM bench_providers WHERE id = $1 FOR UPDATE`, p)
		return err
	})
}

// 3. Advisory lock keyed by provider: same serialization, no row needed.
func holdAdvisoryLock(ctx context.Context, pool *pgxpool.Pool, _ *counters, p uuid.UUID, s, e time.Time) (bool, error) {
	return checkThenInsert(ctx, pool, p, s, e, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1::text, 0))`, p)
		return err
	})
}

func checkThenInsert(ctx context.Context, pool *pgxpool.Pool, p uuid.UUID, s, e time.Time, lock func(pgx.Tx) error) (bool, error) {
	won := false
	err := pgx.BeginTxFunc(ctx, pool, pgx.TxOptions{}, func(tx pgx.Tx) error {
		if err := lock(tx); err != nil {
			return err
		}
		var taken bool
		if err := tx.QueryRow(ctx, overlapExists, p, s, e).Scan(&taken); err != nil || taken {
			return err
		}
		_, err := tx.Exec(ctx, insertPlain, p, s, e)
		won = err == nil
		return err
	})
	return won, err
}

var errVersionMoved = errors.New("version moved")

// 4. Optimistic: read version, check, insert, bump version only if unchanged;
// otherwise roll back and retry. No lock held while checking.
func holdOptimistic(ctx context.Context, pool *pgxpool.Pool, c *counters, p uuid.UUID, s, e time.Time) (bool, error) {
	for {
		won := false
		err := pgx.BeginTxFunc(ctx, pool, pgx.TxOptions{}, func(tx pgx.Tx) error {
			var v int64
			if err := tx.QueryRow(ctx, `SELECT version FROM bench_providers WHERE id = $1`, p).Scan(&v); err != nil {
				return err
			}
			var taken bool
			if err := tx.QueryRow(ctx, overlapExists, p, s, e).Scan(&taken); err != nil || taken {
				return err
			}
			if _, err := tx.Exec(ctx, insertPlain, p, s, e); err != nil {
				return err
			}
			tag, err := tx.Exec(ctx, `UPDATE bench_providers SET version = version + 1 WHERE id = $1 AND version = $2`, p, v)
			if err != nil {
				return err
			}
			if tag.RowsAffected() == 0 {
				return errVersionMoved // rolls back the insert
			}
			won = true
			return nil
		})
		if errors.Is(err, errVersionMoved) {
			c.retries.Add(1)
			continue
		}
		return won, err
	}
}

func pgCode(err error) string {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code
	}
	return ""
}

var benchSetup sync.Once

// benchPool returns a pool sized for the contended benchmarks.
func benchPool(tb testing.TB, conns int32) *pgxpool.Pool {
	tb.Helper()
	cfg, err := pgxpool.ParseConfig(testURL)
	if err != nil {
		tb.Fatal(err)
	}
	cfg.MaxConns, cfg.MinConns = conns, conns
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(pool.Close)
	benchSetup.Do(func() {
		if _, err := pool.Exec(context.Background(), benchSchema); err != nil {
			tb.Fatal(err)
		}
	})
	return pool
}

func newBenchProvider(tb testing.TB, pool *pgxpool.Pool) uuid.UUID {
	tb.Helper()
	id := uuid.New()
	if _, err := pool.Exec(context.Background(), `INSERT INTO bench_providers (id) VALUES ($1)`, id); err != nil {
		tb.Fatal(err)
	}
	return id
}

var benchBase = time.Date(2031, 1, 1, 0, 0, 0, 0, time.UTC)

// TestLockingStrategies_Correct guards the benchmark: every strategy must let
// exactly one of many concurrent same-slot holds win, and persist no overlap
// when ranges partially overlap. A fast but wrong strategy is not a result.
func TestLockingStrategies_Correct(t *testing.T) {
	pool := benchPool(t, 32)
	for _, st := range strategies {
		if st.name == "ExclusionInsert" {
			// Correct when it finishes, but racing conflicting inserts can
			// deadlock-storm for minutes. See TestDeadlockProbe and ADR-002.
			continue
		}
		t.Run(st.name+"/same_slot", func(t *testing.T) {
			p := newBenchProvider(t, pool)
			var won atomic.Int64
			var c counters
			raceAll(t, 200, func(int) {
				ok, err := st.hold(t.Context(), pool, &c, p, benchBase, benchBase.Add(time.Hour))
				if err != nil {
					t.Errorf("hold: %v", err)
				}
				if ok {
					won.Add(1)
				}
			})
			if won.Load() != 1 {
				t.Fatalf("won = %d, want 1", won.Load())
			}
		})
		t.Run(st.name+"/overlapping", func(t *testing.T) {
			p := newBenchProvider(t, pool)
			var c counters
			raceAll(t, 200, func(i int) {
				s := benchBase.Add(time.Duration(i*10) * time.Minute)
				if _, err := st.hold(t.Context(), pool, &c, p, s, s.Add(45*time.Minute)); err != nil {
					t.Errorf("hold: %v", err)
				}
			})
			var overlaps int
			table := "bench_plain"
			if st.name == "ExclusionInsert" || st.name == "ExclusionOnConflict" {
				table = "bench_excl"
			}
			q := fmt.Sprintf(`SELECT count(*) FROM %[1]s a JOIN %[1]s b
				ON a.provider_id = b.provider_id AND a.id < b.id AND a.during && b.during
				WHERE a.provider_id = $1`, table)
			if err := pool.QueryRow(t.Context(), q, p).Scan(&overlaps); err != nil {
				t.Fatal(err)
			}
			if overlaps != 0 {
				t.Fatalf("%d overlapping pairs persisted", overlaps)
			}
		})
	}
}

// TestDeadlockProbe reproduces the ADR-002 deadlock measurement: 200 racing,
// partially overlapping holds, plain INSERT vs ON CONFLICT DO NOTHING, each
// capped at 45s. Opt-in because the plain INSERT run takes the full 45s:
//
//	PROBE_DEADLOCKS=1 go test -tags=integration -run TestDeadlockProbe -v ./internal/booking/
func TestDeadlockProbe(t *testing.T) {
	if os.Getenv("PROBE_DEADLOCKS") == "" {
		t.Skip("set PROBE_DEADLOCKS=1 to run")
	}
	const n = 200
	pool := benchPool(t, 32)
	for _, st := range strategies[:2] { // ExclusionInsert, ExclusionOnConflict
		p := newBenchProvider(t, pool)
		var c counters
		var done atomic.Int64
		ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
		begin := time.Now()
		raceAll(t, n, func(i int) {
			s := benchBase.Add(time.Duration(i*10) * time.Minute)
			if _, err := st.hold(ctx, pool, &c, p, s, s.Add(45*time.Minute)); err == nil {
				done.Add(1)
			}
		})
		cancel()
		t.Logf("%-20s completed=%d/%d elapsed=%s deadlocks=%d",
			st.name, done.Load(), n, time.Since(begin).Round(time.Millisecond), c.deadlocks.Load())
	}
}

func raceAll(t *testing.T, n int, f func(i int)) {
	t.Helper()
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() { <-start; f(i) })
	}
	close(start)
	wg.Wait()
}

// BenchmarkLocking measures each strategy in three scenarios:
//
//   - Uncontended: one goroutine, one provider, back-to-back distinct slots.
//   - HotProvider: 32 goroutines, one provider, all distinct (non-overlapping)
//     slots. Every request could succeed; a strategy that serializes the whole
//     provider pays for it here.
//   - HotSlot: 32 goroutines, one provider, all the same slot. One wins, the
//     rest must be turned away; measures the cost of rejection under contention.
func BenchmarkLocking(b *testing.B) {
	const workers = 32
	pool := benchPool(b, workers)
	parallelism := int(math.Ceil(float64(workers) / float64(runtime.GOMAXPROCS(0))))

	for _, st := range strategies {
		b.Run(st.name+"/Uncontended", func(b *testing.B) {
			p := newBenchProvider(b, pool)
			var c counters
			i := 0
			for b.Loop() {
				s := benchBase.Add(time.Duration(i) * time.Hour)
				i++
				if _, err := st.hold(b.Context(), pool, &c, p, s, s.Add(time.Hour)); err != nil {
					b.Fatal(err)
				}
			}
		})

		b.Run(st.name+"/HotProvider", func(b *testing.B) {
			p := newBenchProvider(b, pool)
			var c counters
			var next atomic.Int64
			b.SetParallelism(parallelism)
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					s := benchBase.Add(time.Duration(next.Add(1)) * time.Hour)
					if _, err := st.hold(context.Background(), pool, &c, p, s, s.Add(time.Hour)); err != nil {
						b.Error(err)
						return
					}
				}
			})
			report(b, &c)
		})

		b.Run(st.name+"/HotSlot", func(b *testing.B) {
			if st.name == "ExclusionInsert" {
				b.Skip("conflicting concurrent inserts can deadlock-storm; see TestDeadlockProbe")
			}
			p := newBenchProvider(b, pool)
			var c counters
			b.SetParallelism(parallelism)
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					if _, err := st.hold(context.Background(), pool, &c, p, benchBase, benchBase.Add(time.Hour)); err != nil {
						b.Error(err)
						return
					}
				}
			})
			report(b, &c)
		})
	}
}

func report(b *testing.B, c *counters) {
	b.ReportMetric(float64(c.deadlocks.Load())/float64(b.N), "deadlocks/op")
	b.ReportMetric(float64(c.retries.Load())/float64(b.N), "retries/op")
}
