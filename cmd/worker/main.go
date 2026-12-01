// Command worker runs background processing: the outbox relay (Postgres →
// NATS JetStream), event consumers, and the delayed-job scheduler.
package main

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"
	_ "time/tzdata"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/sync/errgroup"

	"github.com/trinhtran-it/slotd/internal/booking"
	"github.com/trinhtran-it/slotd/internal/idempotency"
	"github.com/trinhtran-it/slotd/internal/notify"
	"github.com/trinhtran-it/slotd/internal/outbox"
	"github.com/trinhtran-it/slotd/internal/platform/config"
	"github.com/trinhtran-it/slotd/internal/platform/db"
	"github.com/trinhtran-it/slotd/internal/platform/db/sqlc"
	"github.com/trinhtran-it/slotd/internal/platform/httpx"
	"github.com/trinhtran-it/slotd/internal/platform/logging"
	"github.com/trinhtran-it/slotd/internal/platform/natsx"
	"github.com/trinhtran-it/slotd/internal/platform/telemetry"
	"github.com/trinhtran-it/slotd/internal/scheduler"
)

func main() {
	cfg, err := config.Load(os.Getenv)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	logger := logging.New(os.Stdout, cfg.LogLevel)
	slog.SetDefault(logger)

	if err := run(context.Background(), cfg, logger); err != nil {
		logger.Error("worker exited with error", "err", err)
		os.Exit(1)
	}
}

// Periodic housekeeping job kinds.
const (
	kindPurgeIdempotencyKeys = "purge_idempotency_keys"
	kindPurgeOutbox          = "purge_outbox"
	kindPurgeJobs            = "purge_jobs"
)

// defaultAdminAddr serves /metrics and /debug/pprof on loopback only; the api
// uses :6060, so both run side by side on one host.
const defaultAdminAddr = "127.0.0.1:6061"

// run starts the relay, the notifier and the scheduler and stops them on
// SIGINT/SIGTERM: the relay finishes its current batch, the consumer its
// current message, the scheduler its in-flight jobs (up to SHUTDOWN_TIMEOUT).
func run(ctx context.Context, cfg config.Config, logger *slog.Logger) error {
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()

	shutdownTracing, err := telemetry.Setup(ctx, "slotd-worker", cfg.OTLPEndpoint != "")
	if err != nil {
		return err
	}
	defer func() {
		flushCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if ferr := shutdownTracing(flushCtx); ferr != nil {
			logger.WarnContext(flushCtx, "flush traces", "err", ferr)
		}
	}()

	pool, err := db.NewPool(ctx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()
	prometheus.MustRegister(db.NewPoolCollector(pool), outbox.NewBacklogCollector(pool), scheduler.NewQueueCollector(pool))

	nc, err := natsx.Connect(cfg.NATSURL, "slotd-worker", logger)
	if err != nil {
		return err
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		return fmt.Errorf("jetstream: %w", err)
	}
	if err = natsx.EnsureStreams(ctx, js); err != nil {
		return err
	}

	relay := outbox.NewRelay(pool, outbox.NewJetStreamPublisher(js), logger.With("component", "relay"), outbox.Options{})
	notifier := notify.NewConsumer(pool, js, notify.LogSender{Logger: logger.With("component", "notifier")},
		logger.With("component", "notifier"), notify.Options{})

	sched, err := scheduler.New(pool, jobHandlers(pool, logger), logger.With("component", "scheduler"), scheduler.Options{
		Concurrency:  cfg.JobConcurrency,
		DrainTimeout: cfg.ShutdownTimeout,
		Periodic: []scheduler.Periodic{
			{Kind: kindPurgeIdempotencyKeys, Every: time.Hour},
			{Kind: kindPurgeOutbox, Every: time.Hour},
			{Kind: kindPurgeJobs, Every: time.Hour},
		},
	})
	if err != nil {
		return err
	}

	adminAddr := cmp.Or(cfg.AdminAddr, defaultAdminAddr)
	adminLn, err := net.Listen("tcp", adminAddr)
	if err != nil {
		return fmt.Errorf("listen admin %s: %w", adminAddr, err)
	}

	logger.InfoContext(ctx, "worker started", "admin_addr", adminLn.Addr().String())
	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error { return httpx.Serve(gctx, telemetry.NewAdminServer(logger), adminLn, cfg.ShutdownTimeout) })
	g.Go(func() error { return relay.Run(gctx) })
	g.Go(func() error { return notifier.Run(gctx) })
	g.Go(func() error { return sched.Run(gctx) })
	err = g.Wait()
	logger.InfoContext(context.WithoutCancel(ctx), "worker stopped")
	return err
}

// jobHandlers registers every job kind the worker runs.
func jobHandlers(pool *pgxpool.Pool, logger *slog.Logger) map[string]scheduler.Handler {
	q := sqlc.New(pool)
	idem := idempotency.NewPostgresStore(pool)
	log := logger.With("component", "housekeeping")

	handlers := booking.NewPostgresStore(pool).JobHandlers()
	handlers[kindPurgeIdempotencyKeys] = scheduler.HandlerFunc(func(ctx context.Context, _ scheduler.Job) error {
		n, err := idem.Purge(ctx)
		log.InfoContext(ctx, "purged idempotency keys", "deleted", n)
		return err
	})
	handlers[kindPurgeOutbox] = scheduler.HandlerFunc(func(ctx context.Context, _ scheduler.Job) error {
		outboxRows, inboxRows, err := outbox.Purge(ctx, q)
		log.InfoContext(ctx, "purged outbox and inbox", "outbox_deleted", outboxRows, "inbox_deleted", inboxRows)
		return err
	})
	handlers[kindPurgeJobs] = scheduler.HandlerFunc(func(ctx context.Context, _ scheduler.Job) error {
		n, err := scheduler.PurgeFinished(ctx, q)
		log.InfoContext(ctx, "purged finished jobs", "deleted", n)
		return err
	})
	return handlers
}
