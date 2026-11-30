// Package idempotency makes retried POST requests safe. A client sends an
// Idempotency-Key header; the first request with that key executes and its
// response is stored; retries with the same key and request get the stored
// response replayed instead of executing again.
//
//	New key                               execute, store response
//	Same key, same request, completed     replay stored response
//	Same key, same request, in progress   409 idempotency_in_progress
//	Same key, different request           422 idempotency_key_reused
//
// Responses with status >= 500 (and panics) are not stored: the key is released
// so the client can retry a transient failure.
//
// Known limitation: the stored response is written after the business
// transaction commits, not inside it. If the process dies between the two, the
// key stays in_progress until its lease lapses, after which a retry executes
// again; for bookings that retry is rejected (slot_taken / invalid_transition)
// rather than duplicated, because the domain operations themselves are guarded.
package idempotency

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// Header names.
const (
	HeaderKey      = "Idempotency-Key"
	HeaderReplayed = "Idempotent-Replayed"
)

// DefaultLease is how long an in_progress key is protected before another
// request with the same key and payload may take it over. It must exceed the
// longest a request can run (the server's write timeout is 30s).
const DefaultLease = 2 * time.Minute

// Record statuses.
const (
	StatusInProgress = "in_progress"
	StatusCompleted  = "completed"
)

// ErrNotFound is returned by Store.Get for an unknown key.
var ErrNotFound = errors.New("idempotency key not found")

// Record is a stored key.
type Record struct {
	Key         string
	RequestHash []byte
	Status      string
	Response    Response
}

// Response is a stored HTTP response.
type Response struct {
	Code   int
	Header map[string]string
	Body   []byte
}

// Store persists keys. *PostgresStore implements it.
type Store interface {
	// Acquire claims key for a request with hash: a new key, or an in_progress
	// key with the same hash whose lease is older than lease. It reports
	// whether the caller now owns the key.
	Acquire(ctx context.Context, key string, hash []byte, lease time.Duration) (bool, error)
	Get(ctx context.Context, key string) (Record, error)
	Complete(ctx context.Context, key string, resp Response) error
	Release(ctx context.Context, key string) error
}

// RequestHash fingerprints a request: method, path and the JSON body in
// canonical form (object keys sorted, insignificant whitespace removed), so
// semantically identical retries match. Non-JSON bodies are hashed as-is.
func RequestHash(method, path string, body []byte) []byte {
	h := sha256.New()
	fmt.Fprintf(h, "%s %s\n", method, path)
	h.Write(canonicalJSON(body))
	return h.Sum(nil)
}

func canonicalJSON(b []byte) []byte {
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber() // keep numbers exactly as sent
	var v any
	if err := dec.Decode(&v); err != nil || dec.More() {
		return b
	}
	out, err := json.Marshal(v) // map keys are emitted sorted
	if err != nil {
		return b
	}
	return out
}
