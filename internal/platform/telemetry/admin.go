package telemetry

import (
	"log/slog"
	"net/http"
	"net/http/pprof" //nolint:gosec // G108: handlers are mounted on the private admin mux only, never on the public one
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// AdminHandler serves Prometheus metrics (/metrics) and pprof
// (/debug/pprof/). It must only be served on the private admin address:
// profiles expose internals and a CPU profile is an easy way to load a server.
//
// The pprof handlers are mounted explicitly; importing net/http/pprof also
// registers them on http.DefaultServeMux, which slotd never serves.
func AdminHandler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.Handler())
	mux.HandleFunc("GET /debug/pprof/", pprof.Index)
	mux.HandleFunc("GET /debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("GET /debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("GET /debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("GET /debug/pprof/trace", pprof.Trace)
	return mux
}

// NewAdminServer returns the admin HTTP server. Its write timeout leaves room
// for a 30 s CPU profile (/debug/pprof/profile?seconds=30).
func NewAdminServer(logger *slog.Logger) *http.Server {
	return &http.Server{
		Handler:           AdminHandler(),
		ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout:      2 * time.Minute,
		IdleTimeout:       time.Minute,
		ErrorLog:          slog.NewLogLogger(logger.Handler(), slog.LevelWarn),
	}
}
