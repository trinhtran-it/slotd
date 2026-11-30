//go:build integration

// Package dbtest starts a throwaway Postgres for integration tests.
package dbtest

import (
	"context"
	"fmt"
	"io"
	"log"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"

	"github.com/trinhtran-it/slotd/internal/platform/db"
)

// DB is a migrated throwaway database.
type DB struct {
	Pool *pgxpool.Pool
	URL  string // for tests that need their own pool (e.g. a larger one for benchmarks)

	terminate func()
}

// Close closes the pool and removes the container.
func (d *DB) Close() {
	d.Pool.Close()
	d.terminate()
}

// Start runs Postgres 16 in a container, applies migrations and opens a pool.
// Call it once per package from TestMain and Close it when done.
func Start(ctx context.Context) (*DB, error) {
	ctr, err := postgres.Run(ctx, "postgres:16-alpine",
		postgres.WithDatabase("slotd"),
		postgres.WithUsername("slotd"),
		postgres.WithPassword("slotd"),
		postgres.BasicWaitStrategies(),
		testcontainers.WithLogger(log.New(io.Discard, "", 0)),
	)
	if err != nil {
		return nil, fmt.Errorf("start postgres container: %w", err)
	}
	terminate := func() { _ = testcontainers.TerminateContainer(ctr) }

	url, err := ctr.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		terminate()
		return nil, fmt.Errorf("connection string: %w", err)
	}
	if err = db.Migrate(ctx, url); err != nil {
		terminate()
		return nil, err
	}
	pool, err := db.NewPool(ctx, url)
	if err != nil {
		terminate()
		return nil, err
	}
	return &DB{Pool: pool, URL: url, terminate: terminate}, nil
}
