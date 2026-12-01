// Command api serves the slotd HTTP API.
package main

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
	_ "time/tzdata" // embed the IANA database so provider time zones work in minimal images

	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/sync/errgroup"

	"github.com/trinhtran-it/slotd/internal/booking"
	"github.com/trinhtran-it/slotd/internal/httpapi"
	"github.com/trinhtran-it/slotd/internal/idempotency"
	"github.com/trinhtran-it/slotd/internal/platform/config"
	"github.com/trinhtran-it/slotd/internal/platform/db"
	"github.com/trinhtran-it/slotd/internal/platform/httpx"
	"github.com/trinhtran-it/slotd/internal/platform/logging"
	"github.com/trinhtran-it/slotd/internal/platform/telemetry"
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
		logger.Error("api exited with error", "err", err)
		os.Exit(1)
	}
}

// defaultAdminAddr serves /metrics and /debug/pprof on loopback only.
const defaultAdminAddr = "127.0.0.1:6060"

// run wires dependencies and serves until SIGINT/SIGTERM, then drains
// in-flight requests for up to cfg.ShutdownTimeout before closing the pool.
// The public API and the private admin endpoints listen on separate addresses.
func run(ctx context.Context, cfg config.Config, logger *slog.Logger) error {
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()

	shutdownTracing, err := telemetry.Setup(ctx, "slotd-api", cfg.OTLPEndpoint != "")
	if err != nil {
		return err
	}
	defer func() { // after the servers drained: flush the last spans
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
	defer pool.Close() // runs after Serve returns, i.e. after requests have drained
	prometheus.MustRegister(db.NewPoolCollector(pool))

	svc := booking.NewService(booking.NewPostgresStore(pool), cfg.HoldTTL)

	srv := &http.Server{
		Handler:           httpapi.NewHandler(svc, pool, idempotency.NewPostgresStore(pool), logger),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
		ErrorLog:          slog.NewLogLogger(logger.Handler(), slog.LevelWarn),
	}

	// Bind before serving so "address in use" fails startup immediately.
	ln, err := net.Listen("tcp", cfg.HTTPAddr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", cfg.HTTPAddr, err)
	}
	adminAddr := cmp.Or(cfg.AdminAddr, defaultAdminAddr)
	adminLn, err := net.Listen("tcp", adminAddr)
	if err != nil {
		_ = ln.Close()
		return fmt.Errorf("listen admin %s: %w", adminAddr, err)
	}
	logger.InfoContext(ctx, "api listening", "addr", ln.Addr().String(), "admin_addr", adminLn.Addr().String())

	// If either server fails, both stop.
	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error { return httpx.Serve(gctx, srv, ln, cfg.ShutdownTimeout) })
	g.Go(func() error { return httpx.Serve(gctx, telemetry.NewAdminServer(logger), adminLn, cfg.ShutdownTimeout) })
	err = g.Wait()
	logger.InfoContext(context.WithoutCancel(ctx), "api stopped")
	return err
}
