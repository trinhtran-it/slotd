package idempotency

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/trinhtran-it/slotd/internal/platform/db"
	"github.com/trinhtran-it/slotd/internal/platform/db/sqlc"
)

// PostgresStore keeps keys in the idempotency_keys table.
type PostgresStore struct {
	q *sqlc.Queries
}

var _ Store = (*PostgresStore)(nil)

// NewPostgresStore returns a store using pool.
func NewPostgresStore(pool *pgxpool.Pool) *PostgresStore {
	return &PostgresStore{q: sqlc.New(pool)}
}

// Acquire is a single INSERT ... ON CONFLICT statement, so two concurrent
// requests with the same key cannot both acquire it: the unique index makes
// the second wait for the first and then see the conflict.
func (s *PostgresStore) Acquire(ctx context.Context, key string, hash []byte, lease time.Duration) (bool, error) {
	_, err := s.q.AcquireIdempotencyKey(ctx, sqlc.AcquireIdempotencyKeyParams{
		Key: key, RequestHash: hash, LeaseSeconds: lease.Seconds(),
	})
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return false, nil
	case err != nil:
		return false, fmt.Errorf("acquire idempotency key: %w", err)
	default:
		return true, nil
	}
}

// Get returns ErrNotFound for an unknown key.
func (s *PostgresStore) Get(ctx context.Context, key string) (Record, error) {
	row, err := s.q.GetIdempotencyKey(ctx, key)
	if errors.Is(err, pgx.ErrNoRows) {
		return Record{}, ErrNotFound
	}
	if err != nil {
		return Record{}, fmt.Errorf("get idempotency key: %w", err)
	}
	var header map[string]string
	if err := json.Unmarshal(row.ResponseHeaders, &header); err != nil {
		return Record{}, fmt.Errorf("decode stored headers: %w", err)
	}
	return Record{
		Key:         row.Key,
		RequestHash: row.RequestHash,
		Status:      row.Status,
		Response:    Response{Code: int(row.ResponseCode), Header: header, Body: row.ResponseBody},
	}, nil
}

// Complete stores the response of an in_progress key.
func (s *PostgresStore) Complete(ctx context.Context, key string, resp Response) error {
	header, err := json.Marshal(resp.Header)
	if err != nil {
		return fmt.Errorf("encode headers: %w", err)
	}
	if resp.Code < 100 || resp.Code > 599 {
		return fmt.Errorf("invalid status code %d", resp.Code)
	}
	n, err := s.q.CompleteIdempotencyKey(ctx, sqlc.CompleteIdempotencyKeyParams{
		Key:             key,
		ResponseCode:    int32(resp.Code), //nolint:gosec // range checked above
		ResponseHeaders: header,
		ResponseBody:    resp.Body,
	})
	if err != nil {
		return fmt.Errorf("complete idempotency key: %w", err)
	}
	if n == 0 {
		return fmt.Errorf("complete idempotency key %q: no in_progress row (lease taken over?)", key)
	}
	return nil
}

// Release deletes an in_progress key so the request can be retried.
func (s *PostgresStore) Release(ctx context.Context, key string) error {
	if err := s.q.ReleaseIdempotencyKey(ctx, key); err != nil {
		return fmt.Errorf("release idempotency key: %w", err)
	}
	return nil
}

// Retention is how long a key is kept. Clients may safely retry a request
// with the same key for at least this long.
const Retention = 24 * time.Hour

// Purge deletes keys older than Retention and returns how many it deleted.
// An in_progress key that old was abandoned long ago (its lease is minutes).
func (s *PostgresStore) Purge(ctx context.Context) (int64, error) {
	return db.DeleteInBatches(ctx, func(ctx context.Context, batch int32) (int64, error) {
		return s.q.PurgeIdempotencyKeys(ctx, sqlc.PurgeIdempotencyKeysParams{
			OlderThanSeconds: Retention.Seconds(), BatchSize: batch,
		})
	})
}
