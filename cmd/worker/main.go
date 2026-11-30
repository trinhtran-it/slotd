// Command worker runs background processing: the outbox relay (Postgres →
// NATS JetStream) and event consumers. The delayed-job scheduler joins it in a
// later phase.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	_ "time/tzdata"

	"github.com/nats-io/nats.go/jetstream"
	"golang.org/x/sync/errgroup"

	"github.com/trinhtran-it/slotd/internal/notify"
	"github.com/trinhtran-it/slotd/internal/outbox"
	"github.com/trinhtran-it/slotd/internal/platform/config"
	"github.com/trinhtran-it/slotd/internal/platform/db"
	"github.com/trinhtran-it/slotd/internal/platform/logging"
	"github.com/trinhtran-it/slotd/internal/platform/natsx"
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

// run starts the relay and the notifier and stops both on SIGINT/SIGTERM:
// the relay finishes its current batch, the consumer its current message.
func run(ctx context.Context, cfg config.Config, logger *slog.Logger) error {
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := db.NewPool(ctx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()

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

	logger.InfoContext(ctx, "worker started")
	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error { return relay.Run(gctx) })
	g.Go(func() error { return notifier.Run(gctx) })
	err = g.Wait()
	logger.InfoContext(context.WithoutCancel(ctx), "worker stopped")
	return err
}
