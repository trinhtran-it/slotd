// Command migrate applies the embedded database migrations and exits. It runs
// as a one-off step before the api and worker start (a compose service, a
// Kubernetes Job, a release command), so neither binary migrates on boot and
// several replicas never race to apply the same migration.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/trinhtran-it/slotd/internal/platform/config"
	"github.com/trinhtran-it/slotd/internal/platform/db"
	"github.com/trinhtran-it/slotd/internal/platform/logging"
)

func main() {
	cfg, err := config.Load(os.Getenv)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	logger := logging.New(os.Stdout, cfg.LogLevel)
	if err := run(context.Background(), cfg.DatabaseURL, logger); err != nil {
		logger.Error("migrate failed", "err", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, databaseURL string, logger *slog.Logger) error {
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()

	start := time.Now()
	if err := db.Migrate(ctx, databaseURL); err != nil {
		return err
	}
	logger.InfoContext(ctx, "migrations applied", "took", time.Since(start).Round(time.Millisecond).String())
	return nil
}
