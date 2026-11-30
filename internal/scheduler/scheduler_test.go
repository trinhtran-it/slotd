package scheduler

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestBackoff(t *testing.T) {
	const base, maxDelay = time.Second, 10 * time.Minute
	lowest := func(int64) int64 { return 0 }
	highest := func(n int64) int64 { return n - 1 }

	tests := []struct {
		attempt  int
		min, max time.Duration
	}{
		{1, 500 * time.Millisecond, time.Second},
		{2, time.Second, 2 * time.Second},
		{4, 4 * time.Second, 8 * time.Second},
		{10, 256 * time.Second, 512 * time.Second},
		{11, 5 * time.Minute, 10 * time.Minute}, // 1024s capped at 10m
		{64, 5 * time.Minute, 10 * time.Minute}, // no shift overflow
		{0, 5 * time.Minute, 10 * time.Minute},  // nonsense input stays bounded
	}
	for _, tt := range tests {
		if got := backoff(tt.attempt, base, maxDelay, lowest); got != tt.min {
			t.Errorf("attempt %d lowest jitter = %s, want %s", tt.attempt, got, tt.min)
		}
		if got := backoff(tt.attempt, base, maxDelay, highest); got != tt.max {
			t.Errorf("attempt %d highest jitter = %s, want %s", tt.attempt, got, tt.max)
		}
	}
}

func TestPeriodicKey_OnePerWindow(t *testing.T) {
	p := Periodic{Kind: "purge", Every: time.Hour}
	at := func(s string) time.Time {
		ts, err := time.Parse(time.RFC3339, s)
		if err != nil {
			t.Fatal(err)
		}
		return ts
	}
	a := periodicKey(p, at("2026-11-30T09:00:00Z"))
	b := periodicKey(p, at("2026-11-30T09:59:59+00:00"))
	c := periodicKey(p, at("2026-11-30T11:00:00+01:00")) // same instant as 10:00Z
	if a != b || a != "purge@2026-11-30T09:00:00Z" {
		t.Fatalf("same window gave %q and %q", a, b)
	}
	if c != "purge@2026-11-30T10:00:00Z" {
		t.Fatalf("next window = %q", c)
	}
}

func TestJSON_UndecodablePayloadIsPermanent(t *testing.T) {
	h := JSON(func(context.Context, struct{ N int }) error { return nil })
	err := h.Handle(t.Context(), Job{Kind: "k", Payload: []byte(`{"N":"x"}`)})
	if !IsPermanent(err) {
		t.Fatalf("err = %v, want permanent", err)
	}
	if err := h.Handle(t.Context(), Job{Kind: "k", Payload: []byte(`{"N":1}`)}); err != nil {
		t.Fatal(err)
	}
}

func TestPermanent(t *testing.T) {
	base := errors.New("boom")
	err := Permanent(base)
	if !IsPermanent(err) || !errors.Is(err, base) || err.Error() != "boom" {
		t.Fatalf("Permanent(boom) = %v", err)
	}
	if IsPermanent(base) || Permanent(nil) != nil {
		t.Fatal("unmarked or nil errors must not be permanent")
	}
}

func TestNew_Validation(t *testing.T) {
	h := map[string]Handler{"a": HandlerFunc(func(context.Context, Job) error { return nil })}
	tests := []struct {
		name     string
		handlers map[string]Handler
		opts     Options
		want     string
	}{
		{"no handlers", nil, Options{}, "no handlers"},
		{"lease not above timeout", h, Options{JobTimeout: time.Minute, Lease: time.Minute}, "must exceed job timeout"},
		{"periodic without handler", h, Options{Periodic: []Periodic{{Kind: "b", Every: time.Hour}}}, "has no handler"},
		{"periodic too frequent", h, Options{Periodic: []Periodic{{Kind: "a", Every: time.Millisecond}}}, "below 1s"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := New(nil, tt.handlers, nil, tt.opts)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("New() error = %v, want %q", err, tt.want)
			}
		})
	}

	s, err := New(nil, h, nil, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if s.opts.Lease != 60*time.Second || s.opts.Concurrency != 4 || s.WorkerID() == "" {
		t.Fatalf("defaults not applied: %+v", s.opts)
	}
}

func TestTruncate(t *testing.T) {
	long := strings.Repeat("é", 1500) // 3000 bytes
	got := truncate(long)
	if len(got) > 2000+len("…") || !strings.HasSuffix(got, "…") || !strings.HasPrefix(got, "éé") {
		t.Fatalf("truncate: len %d", len(got))
	}
	if truncate("short") != "short" {
		t.Fatal("short strings must be unchanged")
	}
}
