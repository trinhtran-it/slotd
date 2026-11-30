package idempotency

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/trinhtran-it/slotd/internal/platform/httpx"
)

const maxBodyBytes = 1 << 20

// replayedHeaders are the response headers stored and replayed with the body.
var replayedHeaders = []string{"Content-Type", "Location"}

// Middleware applies idempotency to POST requests that carry an
// Idempotency-Key header; other requests pass through. Whether the header is
// required is decided by the API contract (see api/openapi.yaml).
func Middleware(store Store, lease time.Duration, logger *slog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			key := r.Header.Get(HeaderKey)
			if r.Method != http.MethodPost || key == "" {
				next.ServeHTTP(w, r)
				return
			}
			if !validKey(key) {
				httpx.WriteProblem(w, r, http.StatusBadRequest, "bad_request",
					HeaderKey+" must be 1-255 printable ASCII characters")
				return
			}

			body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
			if err != nil {
				httpx.WriteProblem(w, r, http.StatusBadRequest, "bad_request", "cannot read request body")
				return
			}
			r.Body = io.NopCloser(bytes.NewReader(body))
			hash := RequestHash(r.Method, r.URL.Path, body)

			ctx := r.Context()
			acquired, err := store.Acquire(ctx, key, hash, lease)
			if err != nil {
				logger.ErrorContext(ctx, "idempotency acquire", "err", err)
				httpx.WriteProblem(w, r, http.StatusInternalServerError, "internal", "")
				return
			}
			if !acquired {
				respondExisting(w, r, store, key, hash, logger)
				return
			}
			execute(w, r, next, store, key, logger)
		})
	}
}

// execute runs the handler as the key's owner and stores its response.
func execute(w http.ResponseWriter, r *http.Request, next http.Handler, store Store, key string, logger *slog.Logger) {
	// Finish bookkeeping even if the client disconnects.
	bg := context.WithoutCancel(r.Context())
	rec := &recorder{ResponseWriter: w, status: http.StatusOK}
	stored := false
	defer func() {
		// Panics and 5xx release the key so the client may retry.
		if !stored {
			if err := store.Release(bg, key); err != nil {
				logger.ErrorContext(bg, "idempotency release", "err", err)
			}
		}
	}()

	next.ServeHTTP(rec, r)

	if rec.status >= http.StatusInternalServerError {
		return
	}
	header := make(map[string]string, len(replayedHeaders))
	for _, h := range replayedHeaders {
		if v := w.Header().Get(h); v != "" {
			header[h] = v
		}
	}
	if err := store.Complete(bg, key, Response{Code: rec.status, Header: header, Body: rec.body.Bytes()}); err != nil {
		logger.ErrorContext(bg, "idempotency complete", "err", err)
		return
	}
	stored = true
}

// respondExisting answers a request whose key is already taken.
func respondExisting(w http.ResponseWriter, r *http.Request, store Store, key string, hash []byte, logger *slog.Logger) {
	rec, err := store.Get(r.Context(), key)
	switch {
	case errors.Is(err, ErrNotFound):
		// Released between Acquire and Get (the owner failed). Ask for a retry.
		httpx.WriteProblem(w, r, http.StatusConflict, "idempotency_in_progress",
			"a request with this "+HeaderKey+" is being processed; retry later")
	case err != nil:
		logger.ErrorContext(r.Context(), "idempotency get", "err", err)
		httpx.WriteProblem(w, r, http.StatusInternalServerError, "internal", "")
	case !bytes.Equal(rec.RequestHash, hash):
		httpx.WriteProblem(w, r, http.StatusUnprocessableEntity, "idempotency_key_reused",
			HeaderKey+" was already used for a different request")
	case rec.Status == StatusInProgress:
		httpx.WriteProblem(w, r, http.StatusConflict, "idempotency_in_progress",
			"a request with this "+HeaderKey+" is being processed; retry later")
	default:
		for k, v := range rec.Response.Header {
			w.Header().Set(k, v)
		}
		w.Header().Set(HeaderReplayed, "true")
		w.WriteHeader(rec.Response.Code)
		if _, err := w.Write(rec.Response.Body); err != nil {
			logger.DebugContext(r.Context(), "write replayed response", "err", err)
		}
	}
}

func validKey(k string) bool {
	if len(k) == 0 || len(k) > 255 {
		return false
	}
	for i := 0; i < len(k); i++ {
		if k[i] < 0x21 || k[i] > 0x7e {
			return false
		}
	}
	return true
}

// recorder passes the response through while keeping a copy for storage.
type recorder struct {
	http.ResponseWriter
	status      int
	body        bytes.Buffer
	wroteHeader bool
}

func (r *recorder) WriteHeader(code int) {
	if !r.wroteHeader {
		r.status, r.wroteHeader = code, true
	}
	r.ResponseWriter.WriteHeader(code)
}

func (r *recorder) Write(b []byte) (int, error) {
	r.wroteHeader = true
	r.body.Write(b)
	return r.ResponseWriter.Write(b)
}

func (r *recorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }
