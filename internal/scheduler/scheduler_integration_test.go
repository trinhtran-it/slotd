//go:build integration

package scheduler

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/trinhtran-it/slotd/internal/platform/db"
	"github.com/trinhtran-it/slotd/internal/platform/db/dbtest"
	"github.com/trinhtran-it/slotd/internal/platform/db/sqlc"
)

// victimDBEnv carries the database URL to the helper process that plays the
// worker killed in TestScheduler_WorkerKilledMidRun_EveryJobCompletes.
const victimDBEnv = "SLOTD_TEST_VICTIM_DATABASE_URL"

var (
	testPool *pgxpool.Pool
	testURL  string
)

func setup() (func(), error) {
	ctx := context.Background()
	if url := os.Getenv(victimDBEnv); url != "" { // running as the victim process
		pool, err := db.NewPool(ctx, url)
		if err != nil {
			return nil, err
		}
		testPool = pool
		return pool.Close, nil
	}
	tdb, err := dbtest.Start(ctx)
	if err != nil {
		return nil, err
	}
	// Side-effect tables for the test handler: every run, and the idempotent effect.
	_, err = tdb.Pool.Exec(ctx, `
		CREATE TABLE job_runs (job_id bigint NOT NULL, worker text NOT NULL);
		CREATE TABLE job_effects (job_id bigint PRIMARY KEY);`)
	if err != nil {
		tdb.Close()
		return nil, err
	}
	testPool, testURL = tdb.Pool, tdb.URL
	return tdb.Close, nil
}

var discard = slog.New(slog.NewTextHandler(io.Discard, nil))

// Tests share the jobs table, so they run sequentially and start clean.
func reset(t *testing.T) {
	t.Helper()
	if _, err := testPool.Exec(t.Context(), `TRUNCATE jobs, job_runs, job_effects`); err != nil {
		t.Fatal(err)
	}
}

// fast are options for tests: short intervals so failures and recovery show
// up in milliseconds.
func fast(workerID string) Options {
	return Options{
		WorkerID:     workerID,
		PollInterval: 20 * time.Millisecond,
		JobTimeout:   time.Second,
		Lease:        2 * time.Second,
		ReapInterval: 100 * time.Millisecond,
		DrainTimeout: 2 * time.Second,
		BackoffBase:  10 * time.Millisecond,
		BackoffMax:   20 * time.Millisecond,
	}
}

func newScheduler(t *testing.T, handlers map[string]Handler, opts Options) *Scheduler {
	t.Helper()
	s, err := New(testPool, handlers, discard, opts)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// start runs s in the background; the returned stop cancels it and waits.
func start(t *testing.T, s *Scheduler) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	var once sync.Once
	stop = func() {
		once.Do(func() {
			cancel()
			select {
			case err := <-done:
				if err != nil {
					t.Errorf("Run() = %v", err)
				}
			case <-time.After(10 * time.Second):
				t.Error("Run did not return after cancel")
			}
		})
	}
	t.Cleanup(stop)
	return stop
}

func enqueue(t *testing.T, j NewJob) {
	t.Helper()
	if _, err := Enqueue(t.Context(), sqlc.New(testPool), j); err != nil {
		t.Fatal(err)
	}
}

func waitFor(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for %s", timeout, what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func count(t *testing.T, query string, args ...any) int {
	t.Helper()
	var n int
	if err := testPool.QueryRow(context.Background(), query, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

type jobState struct {
	Status    string
	Attempts  int
	LastError string
}

func state(t *testing.T, kind string) jobState {
	t.Helper()
	var s jobState
	err := testPool.QueryRow(t.Context(),
		`SELECT status, attempts, COALESCE(last_error, '') FROM jobs WHERE kind = $1`, kind).
		Scan(&s.Status, &s.Attempts, &s.LastError)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// work is the idempotent test handler: after d it records the run (every run
// counts) and the effect (once per job, ON CONFLICT DO NOTHING).
func work(worker string, d time.Duration) Handler {
	return HandlerFunc(func(ctx context.Context, job Job) error {
		t := time.NewTimer(d)
		defer t.Stop()
		select {
		case <-t.C:
		case <-ctx.Done():
			return ctx.Err()
		}
		if _, err := testPool.Exec(ctx, `INSERT INTO job_runs (job_id, worker) VALUES ($1, $2)`, job.ID, worker); err != nil {
			return err
		}
		_, err := testPool.Exec(ctx, `INSERT INTO job_effects (job_id) VALUES ($1) ON CONFLICT DO NOTHING`, job.ID)
		return err
	})
}

// TestHelperVictimWorker is not a test: it is the worker process that
// TestScheduler_WorkerKilledMidRun_EveryJobCompletes starts and SIGKILLs.
func TestHelperVictimWorker(t *testing.T) {
	if os.Getenv(victimDBEnv) == "" {
		t.Skip("helper process, run by TestScheduler_WorkerKilledMidRun_EveryJobCompletes")
	}
	opts := fast("victim")
	s := newScheduler(t, map[string]Handler{"work": work("victim", 100*time.Millisecond)}, opts)
	_ = s.Run(context.Background()) // until killed
}

// TestScheduler_WorkerKilledMidRun_EveryJobCompletes: three workers share 300
// jobs; one is a separate process, SIGKILLed while it holds claimed jobs. The
// reaper requeues those once their lease lapses, the survivors run them, and
// every job ends succeeded with its effect applied exactly once. Only jobs the
// victim held may run twice (at-least-once); no other job ever does.
func TestScheduler_WorkerKilledMidRun_EveryJobCompletes(t *testing.T) {
	reset(t)
	const n = 300
	for range n {
		enqueue(t, NewJob{Kind: "work"})
	}

	victim := exec.Command(os.Args[0], "-test.run=^TestHelperVictimWorker$", "-test.count=1")
	victim.Env = append(os.Environ(), victimDBEnv+"="+testURL)
	if err := victim.Start(); err != nil {
		t.Fatal(err)
	}
	killed := false
	t.Cleanup(func() {
		if !killed {
			_ = victim.Process.Kill()
			_ = victim.Wait()
		}
	})

	// Mid-run: the victim has finished some jobs and holds others.
	waitFor(t, 30*time.Second, "the victim to be mid-run", func() bool {
		return count(t, `SELECT count(*) FROM job_runs WHERE worker = 'victim'`) >= 4 &&
			count(t, `SELECT count(*) FROM jobs WHERE status = 'running' AND locked_by = 'victim'`) >= 1
	})
	for _, id := range []string{"healthy-1", "healthy-2"} {
		start(t, newScheduler(t, map[string]Handler{"work": work(id, 100*time.Millisecond)}, fast(id)))
	}
	time.Sleep(200 * time.Millisecond) // all three running together

	if err := victim.Process.Kill(); err != nil { // SIGKILL: no cleanup, no outcome recorded
		t.Fatal(err)
	}
	_ = victim.Wait()
	killed = true
	held := count(t, `SELECT count(*) FROM jobs WHERE status = 'running' AND locked_by = 'victim'`)
	if held == 0 {
		t.Fatal("the victim held no jobs when killed; the test proves nothing")
	}
	heldIDs, err := testPool.Query(t.Context(), `SELECT id FROM jobs WHERE status = 'running' AND locked_by = 'victim'`)
	if err != nil {
		t.Fatal(err)
	}
	victimHeld := map[int64]bool{}
	for heldIDs.Next() {
		var id int64
		if serr := heldIDs.Scan(&id); serr != nil {
			t.Fatal(serr)
		}
		victimHeld[id] = true
	}
	heldIDs.Close()

	waitFor(t, 60*time.Second, "every job to succeed", func() bool {
		return count(t, `SELECT count(*) FROM jobs WHERE status = 'succeeded'`) == n
	})

	if got := count(t, `SELECT count(*) FROM job_effects`); got != n {
		t.Fatalf("%d effects, want %d", got, n)
	}
	if got := count(t, `SELECT count(*) FROM jobs WHERE status <> 'succeeded'`); got != 0 {
		t.Fatalf("%d jobs not succeeded", got)
	}
	for id := range victimHeld {
		var attempts int
		var lastErr string
		qerr := testPool.QueryRow(t.Context(), `SELECT attempts, last_error FROM jobs WHERE id = $1`, id).Scan(&attempts, &lastErr)
		if qerr != nil {
			t.Fatal(qerr)
		}
		if attempts < 2 || !strings.HasPrefix(lastErr, "lease expired: worker victim") {
			t.Fatalf("job %d held by the victim: attempts=%d last_error=%q; want reaped and rerun", id, attempts, lastErr)
		}
	}
	rows, err := testPool.Query(t.Context(), `SELECT job_id FROM job_runs GROUP BY job_id HAVING count(*) > 1`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	dupes := 0
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		if !victimHeld[id] {
			t.Errorf("job %d ran twice but the victim never held it", id)
		}
		dupes++
	}
	t.Logf("victim held %d jobs when killed; %d of them had run before the kill and ran again (at-least-once)", held, dupes)
}

func TestScheduler_RunsOnlyDueJobs(t *testing.T) {
	reset(t)
	enqueue(t, NewJob{Kind: "work", DedupKey: "now"})
	enqueue(t, NewJob{Kind: "work", DedupKey: "later", RunAt: time.Now().Add(time.Hour)})
	start(t, newScheduler(t, map[string]Handler{"work": work("w", 0)}, fast("w")))

	waitFor(t, 5*time.Second, "the due job", func() bool {
		return count(t, `SELECT count(*) FROM jobs WHERE dedup_key = 'now' AND status = 'succeeded'`) == 1
	})
	time.Sleep(100 * time.Millisecond)
	if got := count(t, `SELECT count(*) FROM jobs WHERE dedup_key = 'later' AND status = 'queued' AND attempts = 0`); got != 1 {
		t.Fatal("a job scheduled for later was claimed early")
	}
}

func TestScheduler_RetriesWithBackoffThenSucceeds(t *testing.T) {
	reset(t)
	var calls atomic.Int32
	h := HandlerFunc(func(context.Context, Job) error {
		if calls.Add(1) < 3 {
			return errors.New("dependency down")
		}
		return nil
	})
	enqueue(t, NewJob{Kind: "flaky", MaxAttempts: 5})
	start(t, newScheduler(t, map[string]Handler{"flaky": h}, fast("w")))

	waitFor(t, 5*time.Second, "success", func() bool { return state(t, "flaky").Status == "succeeded" })
	if s := state(t, "flaky"); s.Attempts != 3 || s.LastError != "dependency down" {
		t.Fatalf("state = %+v, want 3 attempts and the last error kept", s)
	}
}

func TestScheduler_DeadAfterMaxAttempts(t *testing.T) {
	reset(t)
	h := HandlerFunc(func(context.Context, Job) error { return errors.New("always fails") })
	enqueue(t, NewJob{Kind: "doomed", MaxAttempts: 3})
	start(t, newScheduler(t, map[string]Handler{"doomed": h}, fast("w")))

	waitFor(t, 5*time.Second, "dead", func() bool { return state(t, "doomed").Status == "dead" })
	if s := state(t, "doomed"); s.Attempts != 3 || s.LastError != "always fails" {
		t.Fatalf("state = %+v", s)
	}
	if count(t, `SELECT count(*) FROM jobs WHERE finished_at IS NOT NULL AND locked_by IS NULL`) != 1 {
		t.Fatal("dead job must be finished and unlocked")
	}
}

func TestScheduler_PermanentErrorIsDeadAtOnce(t *testing.T) {
	reset(t)
	h := HandlerFunc(func(context.Context, Job) error { return Permanent(errors.New("booking does not exist")) })
	enqueue(t, NewJob{Kind: "bad", MaxAttempts: 5})
	start(t, newScheduler(t, map[string]Handler{"bad": h}, fast("w")))

	waitFor(t, 5*time.Second, "dead", func() bool { return state(t, "bad").Status == "dead" })
	if s := state(t, "bad"); s.Attempts != 1 {
		t.Fatalf("attempts = %d, want 1 (no retries for permanent errors)", s.Attempts)
	}
}

func TestScheduler_PanicIsRecovered(t *testing.T) {
	reset(t)
	handlers := map[string]Handler{
		"panics": HandlerFunc(func(context.Context, Job) error { panic("nil map") }),
		"work":   work("w", 0),
	}
	enqueue(t, NewJob{Kind: "panics", MaxAttempts: 2})
	enqueue(t, NewJob{Kind: "work"})
	opts := fast("w")
	opts.Concurrency = 1 // the same goroutine must survive the panic to run the next job
	start(t, newScheduler(t, handlers, opts))

	waitFor(t, 5*time.Second, "both jobs to finish", func() bool {
		return state(t, "panics").Status == "dead" && state(t, "work").Status == "succeeded"
	})
	if s := state(t, "panics"); s.Attempts != 2 || s.LastError != "panic: nil map" {
		t.Fatalf("state = %+v", s)
	}
}

func TestScheduler_JobTimeout(t *testing.T) {
	reset(t)
	h := HandlerFunc(func(ctx context.Context, _ Job) error {
		<-ctx.Done()
		return ctx.Err()
	})
	enqueue(t, NewJob{Kind: "slow", MaxAttempts: 1})
	opts := fast("w")
	opts.JobTimeout = 100 * time.Millisecond
	start(t, newScheduler(t, map[string]Handler{"slow": h}, opts))

	waitFor(t, 5*time.Second, "dead", func() bool { return state(t, "slow").Status == "dead" })
	if s := state(t, "slow"); s.LastError != context.DeadlineExceeded.Error() {
		t.Fatalf("last_error = %q", s.LastError)
	}
}

// TestScheduler_GracefulStop_DrainsInFlight: on shutdown the scheduler stops
// claiming, but the job in hand completes.
func TestScheduler_GracefulStop_DrainsInFlight(t *testing.T) {
	reset(t)
	running := make(chan struct{}, 1)
	h := HandlerFunc(func(context.Context, Job) error {
		running <- struct{}{}
		time.Sleep(300 * time.Millisecond) // deliberately ignores ctx: it is not cancelled
		return nil
	})
	for i := range 3 {
		enqueue(t, NewJob{Kind: "job", DedupKey: fmt.Sprint(i)})
	}
	opts := fast("w")
	opts.Concurrency = 1
	stop := start(t, newScheduler(t, map[string]Handler{"job": h}, opts))

	<-running
	stop() // returns only after the in-flight job is recorded

	if got := count(t, `SELECT count(*) FROM jobs WHERE status = 'succeeded'`); got != 1 {
		t.Fatalf("%d succeeded, want 1: the in-flight job must finish", got)
	}
	if got := count(t, `SELECT count(*) FROM jobs WHERE status = 'queued' AND attempts = 0`); got != 2 {
		t.Fatalf("%d untouched, want 2: nothing may be claimed after shutdown starts", got)
	}
}

// TestScheduler_GracefulStop_DeadlineReleasesJob: a job still running at the
// drain deadline is cancelled and put back, without charging the attempt.
func TestScheduler_GracefulStop_DeadlineReleasesJob(t *testing.T) {
	reset(t)
	running := make(chan struct{}, 1)
	h := HandlerFunc(func(ctx context.Context, _ Job) error {
		running <- struct{}{}
		<-ctx.Done()
		return ctx.Err()
	})
	enqueue(t, NewJob{Kind: "long"})
	opts := fast("w")
	opts.JobTimeout = 10 * time.Second
	opts.Lease = 20 * time.Second
	opts.DrainTimeout = 200 * time.Millisecond
	stop := start(t, newScheduler(t, map[string]Handler{"long": h}, opts))

	<-running
	began := time.Now()
	stop()
	if took := time.Since(began); took > 2*time.Second {
		t.Fatalf("stop took %s; the drain deadline is 200ms", took)
	}
	s := state(t, "long")
	if s.Status != "queued" || s.Attempts != 0 || !strings.HasPrefix(s.LastError, "interrupted by shutdown") {
		t.Fatalf("state = %+v, want queued, attempt not charged", s)
	}
}

func TestReap_RequeuesLapsedLeases(t *testing.T) {
	reset(t)
	_, err := testPool.Exec(t.Context(), `
		INSERT INTO jobs (kind, status, attempts, max_attempts, locked_by, locked_until) VALUES
		  ('lapsed',   'running', 1, 5, 'gone', now() - interval '1 second'),
		  ('last-try', 'running', 3, 3, 'gone', now() - interval '1 second'),
		  ('healthy',  'running', 1, 5, 'alive', now() + interval '1 minute')`)
	if err != nil {
		t.Fatal(err)
	}
	newScheduler(t, map[string]Handler{"x": work("w", 0)}, fast("w")).reap(t.Context())

	if s := state(t, "lapsed"); s.Status != "queued" || s.LastError != "lease expired: worker gone stopped responding" {
		t.Fatalf("lapsed = %+v", s)
	}
	if s := state(t, "last-try"); s.Status != "dead" {
		t.Fatalf("last-try = %+v, want dead: a job that kills its worker must not loop forever", s)
	}
	if s := state(t, "healthy"); s.Status != "running" {
		t.Fatalf("healthy = %+v, a live lease must not be reaped", s)
	}
}

// TestComplete_StaleWorkerCannotOverwrite: a worker whose lease lapsed (job
// reaped and claimed by another) must not record an outcome for it.
func TestComplete_StaleWorkerCannotOverwrite(t *testing.T) {
	reset(t)
	q := sqlc.New(testPool)
	enqueue(t, NewJob{Kind: "k"})
	claim := func(worker string) int64 {
		jobs, err := q.ClaimJobs(t.Context(), sqlc.ClaimJobsParams{WorkerID: worker, LeaseSeconds: 60, Kinds: []string{"k"}, BatchSize: 1})
		if err != nil || len(jobs) != 1 {
			t.Fatalf("claim by %s = %v, %v", worker, jobs, err)
		}
		return jobs[0].ID
	}
	id := claim("slow")
	if _, err := testPool.Exec(t.Context(), `UPDATE jobs SET locked_until = now() - interval '1 second'`); err != nil {
		t.Fatal(err)
	}
	if _, err := q.ReapJobs(t.Context()); err != nil {
		t.Fatal(err)
	}
	claim("fast")

	n, err := q.CompleteJob(t.Context(), sqlc.CompleteJobParams{ID: id, WorkerID: "slow"})
	if err != nil || n != 0 {
		t.Fatalf("stale CompleteJob = %d, %v; want 0 rows", n, err)
	}
	if n, err = q.CompleteJob(t.Context(), sqlc.CompleteJobParams{ID: id, WorkerID: "fast"}); err != nil || n != 1 {
		t.Fatalf("owner CompleteJob = %d, %v; want 1 row", n, err)
	}
}

func TestClaim_SkipsLockedAndUnknownKinds(t *testing.T) {
	reset(t)
	q := sqlc.New(testPool)
	for i := range 5 {
		enqueue(t, NewJob{Kind: "known", DedupKey: fmt.Sprint(i)})
	}
	enqueue(t, NewJob{Kind: "unknown"})

	first, err := q.ClaimJobs(t.Context(), sqlc.ClaimJobsParams{WorkerID: "a", LeaseSeconds: 60, Kinds: []string{"known"}, BatchSize: 3})
	if err != nil || len(first) != 3 {
		t.Fatalf("first claim = %d jobs, %v; want 3", len(first), err)
	}
	second, err := q.ClaimJobs(t.Context(), sqlc.ClaimJobsParams{WorkerID: "b", LeaseSeconds: 60, Kinds: []string{"known"}, BatchSize: 10})
	if err != nil || len(second) != 2 {
		t.Fatalf("second claim = %d jobs, %v; want the remaining 2 known jobs", len(second), err)
	}
	if s := state(t, "unknown"); s.Status != "queued" {
		t.Fatal("a job without a handler on this worker was claimed")
	}
}

func TestEnqueue_DedupKey(t *testing.T) {
	reset(t)
	q := sqlc.New(testPool)
	for i, want := range []bool{true, false} {
		inserted, err := Enqueue(t.Context(), q, NewJob{Kind: "k", DedupKey: "expire_hold:123"})
		if err != nil || inserted != want {
			t.Fatalf("enqueue #%d = %v, %v; want %v", i+1, inserted, err, want)
		}
	}
	if got := count(t, `SELECT count(*) FROM jobs`); got != 1 {
		t.Fatalf("%d jobs, want 1", got)
	}
}

// TestPeriodic_OneRunPerWindowAcrossSchedulers: three schedulers enqueue the
// same periodic job; each window gets exactly one row.
func TestPeriodic_OneRunPerWindowAcrossSchedulers(t *testing.T) {
	reset(t)
	p := Periodic{Kind: "purge", Every: time.Hour}
	now := time.Now()
	var wg sync.WaitGroup
	for i := range 3 {
		s := newScheduler(t, map[string]Handler{"purge": work("w", 0)}, Options{WorkerID: fmt.Sprint(i), Periodic: []Periodic{p}})
		wg.Go(func() {
			s.enqueuePeriodic(t.Context(), p, now)
			s.enqueuePeriodic(t.Context(), p, now.Add(time.Hour))
		})
	}
	wg.Wait()
	if got := count(t, `SELECT count(*) FROM jobs WHERE kind = 'purge'`); got != 2 {
		t.Fatalf("%d purge jobs, want 2 (one per window)", got)
	}
}

func TestPurgeFinished_KeepsRecentAndUnfinished(t *testing.T) {
	reset(t)
	_, err := testPool.Exec(t.Context(), `
		INSERT INTO jobs (kind, status, max_attempts, finished_at) VALUES
		  ('old-ok',     'succeeded', 1, now() - interval '8 days'),
		  ('recent-ok',  'succeeded', 1, now() - interval '1 day'),
		  ('old-dead',   'dead',      1, now() - interval '31 days'),
		  ('young-dead', 'dead',      1, now() - interval '8 days');
		INSERT INTO jobs (kind, max_attempts, created_at) VALUES ('queued', 1, now() - interval '90 days')`)
	if err != nil {
		t.Fatal(err)
	}
	n, err := PurgeFinished(t.Context(), sqlc.New(testPool))
	if err != nil || n != 2 {
		t.Fatalf("PurgeFinished = %d, %v; want 2", n, err)
	}
	if got := count(t, `SELECT count(*) FROM jobs WHERE kind IN ('recent-ok', 'young-dead', 'queued')`); got != 3 {
		t.Fatalf("%d kept, want 3", got)
	}
}

// BenchmarkScheduler_Throughput measures end-to-end jobs/s for no-op jobs:
// claim, run and record, against the containerized Postgres. It is the
// queue's own overhead; real handlers add their work on top.
func BenchmarkScheduler_Throughput(b *testing.B) {
	noop := map[string]Handler{"noop": HandlerFunc(func(context.Context, Job) error { return nil })}
	for _, conc := range []int{1, 8, 32} {
		b.Run(fmt.Sprintf("concurrency=%d", conc), func(b *testing.B) {
			ctx := context.Background()
			if _, err := testPool.Exec(ctx, `TRUNCATE jobs`); err != nil {
				b.Fatal(err)
			}
			if _, err := testPool.Exec(ctx, `INSERT INTO jobs (kind, max_attempts)
				SELECT 'noop', 1 FROM generate_series(1, $1)`, b.N); err != nil {
				b.Fatal(err)
			}
			s, err := New(testPool, noop, discard, Options{WorkerID: "bench", Concurrency: conc, PollInterval: 10 * time.Millisecond})
			if err != nil {
				b.Fatal(err)
			}
			runCtx, cancel := context.WithCancel(ctx)
			done := make(chan error, 1)

			b.ResetTimer()
			go func() { done <- s.Run(runCtx) }()
			for {
				var left int
				if err := testPool.QueryRow(ctx, `SELECT count(*) FROM jobs WHERE status <> 'succeeded'`).Scan(&left); err != nil {
					b.Fatal(err)
				}
				if left == 0 {
					break
				}
				time.Sleep(5 * time.Millisecond)
			}
			b.StopTimer()

			cancel()
			if err := <-done; err != nil {
				b.Fatal(err)
			}
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "jobs/s")
		})
	}
}

func TestQueueCollector(t *testing.T) {
	reset(t)
	_, err := testPool.Exec(t.Context(), `
		INSERT INTO jobs (kind, status, max_attempts, run_at, locked_by, locked_until) VALUES
		  ('a', 'queued',  1, now() - interval '30 seconds', NULL, NULL),
		  ('a', 'queued',  1, now() - interval '5 seconds', NULL, NULL),
		  ('a', 'queued',  1, now() + interval '1 day', NULL, NULL),
		  ('a', 'running', 1, now(), 'w', now() + interval '1 minute'),
		  ('b', 'dead',    1, now(), NULL, NULL),
		  ('b', 'succeeded', 1, now(), NULL, NULL)`)
	if err != nil {
		t.Fatal(err)
	}
	reg := prometheus.NewPedanticRegistry()
	reg.MustRegister(NewQueueCollector(testPool))
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]float64{}
	for _, mf := range mfs {
		for _, m := range mf.GetMetric() {
			key := mf.GetName()
			for _, l := range m.GetLabel() {
				key += "," + l.GetValue()
			}
			got[key] = m.GetGauge().GetValue()
		}
	}
	want := map[string]float64{
		"slotd_job_queue_depth,a,due": 2, "slotd_job_queue_depth,a,scheduled": 1,
		"slotd_job_queue_depth,a,running": 1, "slotd_job_queue_depth,a,dead": 0,
		"slotd_job_queue_depth,b,dead": 1, "slotd_job_queue_depth,b,due": 0,
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("%s = %v, want %v", k, got[k], v)
		}
	}
	if lag := got["slotd_job_queue_lag_seconds,a"]; lag < 30 || lag > 60 {
		t.Errorf("lag for a = %v, want about 30s (the most overdue due job)", lag)
	}
}
