// Package config loads process configuration from environment variables into a
// typed struct and validates it once at startup, so a misconfigured process
// fails fast instead of at first use.
package config

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"strconv"
	"time"
)

// Config is the configuration of both binaries (api and worker); each uses
// the fields it needs.
type Config struct {
	HTTPAddr        string        // HTTP_ADDR, default ":8080" (api)
	DatabaseURL     string        // DATABASE_URL, required
	NATSURL         string        // NATS_URL, default "nats://localhost:4222" (worker)
	LogLevel        slog.Level    // LOG_LEVEL: debug|info|warn|error, default info
	ShutdownTimeout time.Duration // SHUTDOWN_TIMEOUT, default 15s
	HoldTTL         time.Duration // HOLD_TTL, how long a held booking blocks a slot, default 10m
	JobConcurrency  int           // JOB_CONCURRENCY, jobs a worker runs at once, default 4 (worker)
	// AdminAddr is ADMIN_ADDR, the private address serving /metrics and
	// /debug/pprof. Empty means the binary's default (api 127.0.0.1:6060,
	// worker 127.0.0.1:6061). Never expose it publicly.
	AdminAddr string
	// OTLPEndpoint is OTEL_EXPORTER_OTLP_ENDPOINT. Traces are exported only
	// when it is set; the exporter reads it (and the other OTEL_* variables) itself.
	OTLPEndpoint string
}

// Load reads configuration through getenv (os.Getenv in production) and
// returns every validation problem at once, joined.
func Load(getenv func(string) string) (Config, error) {
	var errs []error
	get := func(key, def string) string {
		if v := getenv(key); v != "" {
			return v
		}
		return def
	}
	dur := func(key, def string, lo, hi time.Duration) time.Duration {
		raw := get(key, def)
		d, err := time.ParseDuration(raw)
		switch {
		case err != nil:
			errs = append(errs, fmt.Errorf("%s: %q is not a duration", key, raw))
		case d < lo || d > hi:
			errs = append(errs, fmt.Errorf("%s: %s must be between %s and %s", key, d, lo, hi))
		}
		return d
	}

	cfg := Config{
		HTTPAddr:        get("HTTP_ADDR", ":8080"),
		DatabaseURL:     getenv("DATABASE_URL"),
		NATSURL:         get("NATS_URL", "nats://localhost:4222"),
		ShutdownTimeout: dur("SHUTDOWN_TIMEOUT", "15s", time.Second, 5*time.Minute),
		HoldTTL:         dur("HOLD_TTL", "10m", time.Minute, 24*time.Hour),
	}

	cfg.AdminAddr = getenv("ADMIN_ADDR")
	if cfg.AdminAddr != "" {
		if _, _, err := net.SplitHostPort(cfg.AdminAddr); err != nil {
			errs = append(errs, fmt.Errorf("ADMIN_ADDR: %q must be host:port", cfg.AdminAddr))
		}
	}
	cfg.OTLPEndpoint = getenv("OTEL_EXPORTER_OTLP_ENDPOINT")
	if cfg.OTLPEndpoint != "" {
		if u, err := url.Parse(cfg.OTLPEndpoint); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			errs = append(errs, errors.New("OTEL_EXPORTER_OTLP_ENDPOINT: must be an http:// or https:// URL"))
		}
	}

	rawConc := get("JOB_CONCURRENCY", "4")
	if n, err := strconv.Atoi(rawConc); err != nil || n < 1 || n > 256 {
		errs = append(errs, fmt.Errorf("JOB_CONCURRENCY: %q must be an integer between 1 and 256", rawConc))
	} else {
		cfg.JobConcurrency = n
	}

	if _, _, err := net.SplitHostPort(cfg.HTTPAddr); err != nil {
		errs = append(errs, fmt.Errorf("HTTP_ADDR: %q must be host:port", cfg.HTTPAddr))
	}

	// Never echo DATABASE_URL: it usually contains a password.
	if cfg.DatabaseURL == "" {
		errs = append(errs, errors.New("DATABASE_URL: required"))
	} else if u, err := url.Parse(cfg.DatabaseURL); err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") {
		errs = append(errs, errors.New("DATABASE_URL: must be a postgres:// URL"))
	}

	if u, err := url.Parse(cfg.NATSURL); err != nil || (u.Scheme != "nats" && u.Scheme != "tls") {
		errs = append(errs, errors.New("NATS_URL: must be a nats:// or tls:// URL"))
	}

	if err := cfg.LogLevel.UnmarshalText([]byte(get("LOG_LEVEL", "info"))); err != nil {
		errs = append(errs, fmt.Errorf("LOG_LEVEL: %q must be debug, info, warn or error", getenv("LOG_LEVEL")))
	}

	if err := errors.Join(errs...); err != nil {
		return Config{}, fmt.Errorf("invalid configuration:\n%w", err)
	}
	return cfg, nil
}
