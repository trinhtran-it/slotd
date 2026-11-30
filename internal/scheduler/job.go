package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/trinhtran-it/slotd/internal/platform/db/sqlc"
)

// DefaultMaxAttempts applies when NewJob.MaxAttempts is zero. With the default
// backoff (1s doubling, capped at 10m) the retries span roughly 15 minutes.
const DefaultMaxAttempts = 10

// NewJob describes a job to enqueue.
type NewJob struct {
	Kind        string
	Payload     any       // JSON-encoded; nil means {}
	RunAt       time.Time // zero means now (the database's clock)
	MaxAttempts int       // zero means DefaultMaxAttempts
	// DedupKey makes the enqueue idempotent: if a job with this key exists,
	// Enqueue does nothing and reports false.
	DedupKey string
}

// Enqueue inserts j using q, which may be bound to the caller's transaction.
// It reports whether a job was inserted (false: DedupKey already present).
func Enqueue(ctx context.Context, q *sqlc.Queries, j NewJob) (bool, error) {
	if j.Kind == "" {
		return false, errors.New("enqueue: kind is required")
	}
	payload := []byte("{}")
	if j.Payload != nil {
		var err error
		if payload, err = json.Marshal(j.Payload); err != nil {
			return false, fmt.Errorf("enqueue %s: encode payload: %w", j.Kind, err)
		}
	}
	maxAttempts := j.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = DefaultMaxAttempts
	}
	params := sqlc.EnqueueJobParams{Kind: j.Kind, Payload: payload, MaxAttempts: int32(min(maxAttempts, 1000))} //nolint:gosec // clamped
	if !j.RunAt.IsZero() {
		params.RunAt = &j.RunAt
	}
	if j.DedupKey != "" {
		params.DedupKey = &j.DedupKey
	}
	n, err := q.EnqueueJob(ctx, params)
	if err != nil {
		return false, fmt.Errorf("enqueue %s: %w", j.Kind, err)
	}
	return n == 1, nil
}

// Job is a claimed job as handlers see it.
type Job struct {
	ID          int64
	Kind        string
	Payload     json.RawMessage
	Attempt     int // 1 on the first run
	MaxAttempts int
}

// Handler runs one kind of job. It must be idempotent (see the package doc)
// and should return promptly when ctx is cancelled.
type Handler interface {
	Handle(ctx context.Context, job Job) error
}

// HandlerFunc adapts a function to Handler.
type HandlerFunc func(ctx context.Context, job Job) error

// Handle calls f.
func (f HandlerFunc) Handle(ctx context.Context, job Job) error { return f(ctx, job) }

// JSON adapts a function taking a decoded payload. A payload that does not
// decode is a permanent failure: retrying cannot fix it.
func JSON[T any](fn func(ctx context.Context, payload T) error) Handler {
	return HandlerFunc(func(ctx context.Context, job Job) error {
		var p T
		if err := json.Unmarshal(job.Payload, &p); err != nil {
			return Permanent(fmt.Errorf("decode %s payload: %w", job.Kind, err))
		}
		return fn(ctx, p)
	})
}

type permanentError struct{ err error }

func (e permanentError) Error() string { return e.err.Error() }
func (e permanentError) Unwrap() error { return e.err }

// Permanent marks err as not worth retrying: the job goes straight to dead.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return permanentError{err: err}
}

// IsPermanent reports whether err was marked with Permanent.
func IsPermanent(err error) bool {
	var p permanentError
	return errors.As(err, &p)
}
