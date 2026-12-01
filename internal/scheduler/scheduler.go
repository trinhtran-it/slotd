package scheduler

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	randv2 "math/rand/v2"
	"os"
	"runtime/debug"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/sync/errgroup"

	"github.com/trinhtran-it/slotd/internal/platform/db/sqlc"
)

var tracer = otel.Tracer("github.com/trinhtran-it/slotd/internal/scheduler")

// Periodic enqueues a job of Kind once per Every-long window, cluster-wide:
// every scheduler tries, and the window's dedup key lets exactly one insert
// win. Windows are aligned to UTC (Every = 1h runs at the top of the hour).
type Periodic struct {
	Kind  string
	Every time.Duration
}

// Options tune a Scheduler. Zero values take the defaults.
type Options struct {
	WorkerID     string        // recorded in locked_by, default host-pid-random
	Concurrency  int           // jobs run at once, default 4
	PollInterval time.Duration // how often an idle scheduler looks for due jobs, default 1s
	JobTimeout   time.Duration // per-job context deadline, default 30s
	Lease        time.Duration // how long a claim is valid; must exceed JobTimeout, default JobTimeout+30s
	ReapInterval time.Duration // how often lapsed leases are requeued, default 15s
	DrainTimeout time.Duration // how long in-flight jobs may finish after shutdown starts, default 10s
	BackoffBase  time.Duration // delay before the first retry, doubling per attempt, default 1s
	BackoffMax   time.Duration // retry delay cap, default 10m
	Periodic     []Periodic
}

// Scheduler claims and runs jobs. Run several (in one process or many) for
// throughput and availability; SKIP LOCKED keeps them from colliding.
type Scheduler struct {
	q        *sqlc.Queries
	handlers map[string]Handler
	kinds    []string
	logger   *slog.Logger
	opts     Options
}

// New returns a scheduler running jobs of the kinds in handlers. It only ever
// claims those kinds, so during a rolling deploy an older worker leaves new
// kinds for the workers that know them.
func New(pool *pgxpool.Pool, handlers map[string]Handler, logger *slog.Logger, opts Options) (*Scheduler, error) {
	if len(handlers) == 0 {
		return nil, errors.New("scheduler: no handlers")
	}
	setDefaults(&opts)
	if opts.Lease <= opts.JobTimeout {
		return nil, fmt.Errorf("scheduler: lease %s must exceed job timeout %s", opts.Lease, opts.JobTimeout)
	}
	if opts.BackoffMax < opts.BackoffBase {
		return nil, fmt.Errorf("scheduler: backoff max %s is below base %s", opts.BackoffMax, opts.BackoffBase)
	}
	for _, p := range opts.Periodic {
		if _, ok := handlers[p.Kind]; !ok {
			return nil, fmt.Errorf("scheduler: periodic job %q has no handler", p.Kind)
		}
		if p.Every < time.Second {
			return nil, fmt.Errorf("scheduler: periodic job %q: interval %s is below 1s", p.Kind, p.Every)
		}
	}
	kinds := make([]string, 0, len(handlers))
	for k := range handlers {
		kinds = append(kinds, k)
	}
	slices.Sort(kinds)
	return &Scheduler{q: sqlc.New(pool), handlers: handlers, kinds: kinds, logger: logger, opts: opts}, nil
}

func setDefaults(o *Options) {
	if o.WorkerID == "" {
		o.WorkerID = defaultWorkerID()
	}
	if o.Concurrency <= 0 {
		o.Concurrency = 4
	}
	if o.PollInterval <= 0 {
		o.PollInterval = time.Second
	}
	if o.JobTimeout <= 0 {
		o.JobTimeout = 30 * time.Second
	}
	if o.Lease <= 0 {
		o.Lease = o.JobTimeout + 30*time.Second
	}
	if o.ReapInterval <= 0 {
		o.ReapInterval = 15 * time.Second
	}
	if o.DrainTimeout <= 0 {
		o.DrainTimeout = 10 * time.Second
	}
	if o.BackoffBase <= 0 {
		o.BackoffBase = time.Second
	}
	if o.BackoffMax <= 0 {
		o.BackoffMax = 10 * time.Minute
	}
}

func defaultWorkerID() string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "worker"
	}
	var b [3]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("%s-%d-%x", host, os.Getpid(), b)
}

// WorkerID is the identity this scheduler records in locked_by.
func (s *Scheduler) WorkerID() string { return s.opts.WorkerID }

// Run claims and runs jobs until ctx is cancelled. Then it stops claiming and
// waits for in-flight jobs; any still running after DrainTimeout have their
// context cancelled and are released back to the queue.
//
// One fetcher claims at most as many jobs as there are idle workers, so a
// claimed job starts at once instead of waiting in memory while its lease runs.
func (s *Scheduler) Run(ctx context.Context) error {
	s.logger.InfoContext(ctx, "scheduler started",
		"worker_id", s.opts.WorkerID, "concurrency", s.opts.Concurrency, "kinds", s.kinds)

	// In-flight jobs run on jobCtx, which outlives ctx by up to DrainTimeout.
	jobCtx, interrupt := context.WithCancel(context.WithoutCancel(ctx))
	defer interrupt()

	work := make(chan sqlc.Job) // unbuffered: handed straight to an idle worker
	freed := make(chan struct{}, 1)
	var idle atomic.Int64
	idle.Store(int64(s.opts.Concurrency))

	var workers errgroup.Group
	for range s.opts.Concurrency {
		workers.Go(func() error {
			for j := range work {
				s.execute(jobCtx, j)
				idle.Add(1)
				select {
				case freed <- struct{}{}:
				default:
				}
			}
			return nil
		})
	}
	drained := make(chan struct{})

	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		defer close(work) // workers finish what they hold, then exit
		s.fetchLoop(gctx, work, &idle, freed)
		return nil
	})
	g.Go(func() error { s.reapLoop(gctx); return nil })
	g.Go(func() error { s.periodicLoop(gctx); return nil })
	g.Go(func() error {
		err := workers.Wait()
		close(drained)
		return err
	})
	g.Go(func() error {
		select {
		case <-drained:
			return nil
		case <-gctx.Done():
		}
		t := time.NewTimer(s.opts.DrainTimeout)
		defer t.Stop()
		select {
		case <-drained:
		case <-t.C:
			s.logger.WarnContext(jobCtx, "drain deadline reached; interrupting in-flight jobs", "worker_id", s.opts.WorkerID)
			interrupt()
		}
		return nil
	})

	err := g.Wait()
	s.logger.InfoContext(jobCtx, "scheduler stopped", "worker_id", s.opts.WorkerID)
	return err
}

func (s *Scheduler) fetchLoop(ctx context.Context, work chan<- sqlc.Job, idle *atomic.Int64, freed <-chan struct{}) {
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		case <-freed:
		}
		// Claim while workers are idle and due jobs remain.
		for ctx.Err() == nil {
			n := idle.Load()
			if n == 0 {
				break // a finishing worker signals freed
			}
			jobs, err := s.claim(ctx, n)
			if err != nil {
				s.logger.ErrorContext(ctx, "claim jobs", "err", err)
				break
			}
			idle.Add(-int64(len(jobs)))
			for _, j := range jobs {
				work <- j // an idle worker is waiting for each
			}
			if int64(len(jobs)) < n {
				break // nothing else is due
			}
		}
		timer.Reset(s.opts.PollInterval)
	}
}

// claim is not cancelled by shutdown: a claim committed on the server but
// abandoned by the client would strand its jobs until their lease lapsed.
func (s *Scheduler) claim(ctx context.Context, n int64) ([]sqlc.Job, error) {
	qctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	return s.q.ClaimJobs(qctx, sqlc.ClaimJobsParams{
		WorkerID:     s.opts.WorkerID,
		LeaseSeconds: s.opts.Lease.Seconds(),
		Kinds:        s.kinds,
		BatchSize:    int32(min(n, 1000)), //nolint:gosec // clamped
	})
}

// execute runs one claimed job and records the outcome. ctx is cancelled only
// by the drain deadline.
func (s *Scheduler) execute(ctx context.Context, row sqlc.Job) {
	job := Job{
		ID: row.ID, Kind: row.Kind, Payload: row.Payload,
		Attempt: int(row.Attempts), MaxAttempts: int(row.MaxAttempts),
	}
	// Each run is a root span: the work a job does (SQL, events it emits, and
	// through the outbox the notifications they cause) hangs off it.
	runCtx, span := tracer.Start(ctx, "job "+job.Kind, trace.WithAttributes(
		attribute.Int64("job.id", job.ID),
		attribute.String("job.kind", job.Kind),
		attribute.Int("job.attempt", job.Attempt),
	))
	log := s.logger.With("job_id", job.ID, "kind", job.Kind, "attempt", job.Attempt, "worker_id", s.opts.WorkerID)
	start := time.Now()
	err := s.call(runCtx, log, job)
	took := time.Since(start)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "job failed")
	}
	span.End()
	outcome := "succeeded"
	defer func() { jobDuration.WithLabelValues(job.Kind, outcome).Observe(took.Seconds()) }()

	// The outcome is recorded even if the drain deadline cancelled ctx.
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	var (
		n     int64
		dbErr error
	)
	switch {
	case err == nil:
		n, dbErr = s.q.CompleteJob(rctx, sqlc.CompleteJobParams{ID: job.ID, WorkerID: s.opts.WorkerID})
		log.InfoContext(rctx, "job succeeded", "took", took)
	case ctx.Err() != nil:
		outcome = "released"
		n, dbErr = s.q.ReleaseJob(rctx, sqlc.ReleaseJobParams{
			ID: job.ID, WorkerID: s.opts.WorkerID, LastError: truncate("interrupted by shutdown: " + err.Error()),
		})
		log.WarnContext(rctx, "job interrupted by shutdown; released", "err", err)
	case IsPermanent(err) || job.Attempt >= job.MaxAttempts:
		outcome = "dead"
		n, dbErr = s.q.BuryJob(rctx, sqlc.BuryJobParams{ID: job.ID, WorkerID: s.opts.WorkerID, LastError: truncate(err.Error())})
		log.ErrorContext(rctx, "job dead", "err", err, "permanent", IsPermanent(err))
	default:
		outcome = "retry"
		delay := backoff(job.Attempt, s.opts.BackoffBase, s.opts.BackoffMax, randv2.Int64N)
		n, dbErr = s.q.RetryJob(rctx, sqlc.RetryJobParams{
			ID: job.ID, WorkerID: s.opts.WorkerID, LastError: truncate(err.Error()), DelaySeconds: delay.Seconds(),
		})
		log.WarnContext(rctx, "job failed; will retry", "err", err, "retry_in", delay)
	}
	switch {
	case dbErr != nil:
		// The lease lapses and the reaper requeues the job.
		log.ErrorContext(rctx, "record job outcome", "err", dbErr)
	case n == 0:
		log.WarnContext(rctx, "lease lost before the outcome was recorded; the job was reaped and may run again")
	}
}

// call runs the handler under the job timeout and turns a panic into an error,
// so one bad job cannot take the worker down.
func (s *Scheduler) call(ctx context.Context, log *slog.Logger, job Job) (err error) {
	ctx, cancel := context.WithTimeout(ctx, s.opts.JobTimeout)
	defer cancel()
	defer func() {
		if r := recover(); r != nil {
			log.ErrorContext(ctx, "job panicked", "panic", r, "stack", string(debug.Stack()))
			err = fmt.Errorf("panic: %v", r)
		}
	}()
	return s.handlers[job.Kind].Handle(ctx, job)
}

func (s *Scheduler) reapLoop(ctx context.Context) {
	t := time.NewTicker(s.opts.ReapInterval)
	defer t.Stop()
	for {
		s.reap(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// reap requeues jobs whose lease lapsed. Any scheduler may reap any job; row
// locks make concurrent reapers skip rows another already changed.
func (s *Scheduler) reap(ctx context.Context) {
	rows, err := s.q.ReapJobs(ctx)
	if err != nil {
		if ctx.Err() == nil {
			s.logger.ErrorContext(ctx, "reap jobs", "err", err)
		}
		return
	}
	for _, r := range rows {
		log := s.logger.With("job_id", r.ID, "kind", r.Kind, "attempts", r.Attempts)
		if r.Status == "dead" {
			log.ErrorContext(ctx, "job lease expired on its last attempt; dead")
		} else {
			log.WarnContext(ctx, "job lease expired; requeued")
		}
	}
}

func (s *Scheduler) periodicLoop(ctx context.Context) {
	if len(s.opts.Periodic) == 0 {
		return
	}
	// Check several times per window so a late tick never skips one.
	check := time.Minute
	for _, p := range s.opts.Periodic {
		check = min(check, p.Every/4)
	}
	t := time.NewTicker(max(check, 100*time.Millisecond))
	defer t.Stop()
	for {
		for _, p := range s.opts.Periodic {
			s.enqueuePeriodic(ctx, p, time.Now())
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

func (s *Scheduler) enqueuePeriodic(ctx context.Context, p Periodic, now time.Time) {
	key := periodicKey(p, now)
	inserted, err := Enqueue(ctx, s.q, NewJob{Kind: p.Kind, DedupKey: key})
	switch {
	case err != nil && ctx.Err() == nil:
		s.logger.ErrorContext(ctx, "enqueue periodic job", "kind", p.Kind, "err", err)
	case inserted:
		s.logger.DebugContext(ctx, "periodic job enqueued", "kind", p.Kind, "dedup_key", key)
	}
}

// periodicKey names the window containing now, e.g.
// "purge_idempotency_keys@2026-11-30T09:00:00Z" for Every = 1h.
func periodicKey(p Periodic, now time.Time) string {
	return p.Kind + "@" + now.UTC().Truncate(p.Every).Format(time.RFC3339)
}

// backoff is exponential with "equal jitter": half the delay is fixed, half
// random, so retries of jobs that failed together (a database blip) spread out
// instead of returning in lockstep, yet never retry almost immediately.
func backoff(attempt int, base, maxDelay time.Duration, randN func(int64) int64) time.Duration {
	d := maxDelay
	if shift := attempt - 1; shift >= 0 && shift < 32 {
		if e := base << shift; e > 0 && e < maxDelay {
			d = e
		}
	}
	half := d / 2
	return half + time.Duration(randN(int64(d-half)+1))
}

func truncate(s string) string {
	const limit = 2000
	if len(s) <= limit {
		return s
	}
	return strings.ToValidUTF8(s[:limit], "") + "…"
}
