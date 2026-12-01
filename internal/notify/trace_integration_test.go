//go:build integration

package notify

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/trinhtran-it/slotd/internal/availability"
	"github.com/trinhtran-it/slotd/internal/booking"
	"github.com/trinhtran-it/slotd/internal/outbox"
)

// TestTrace_OneTraceFromRequestToEmail: a booking made under a request span
// produces one trace that continues through the outbox row, the relay's
// publish, the NATS message and the consumer, down to the email send:
//
//	request → InsertHold (SQL) …
//	        └ publish booking.held.v1 → process booking.held.v1 → send email
func TestTrace_OneTraceFromRequestToEmail(t *testing.T) {
	rec := spanRecorder()

	startConsumer(t, LogSender{Logger: discard}, 5)
	if _, err := testPool.Exec(t.Context(), `UPDATE outbox SET published_at = now() WHERE published_at IS NULL`); err != nil {
		t.Fatal(err)
	}
	relayCtx, stopRelay := context.WithCancel(t.Context())
	relayDone := make(chan error, 1)
	go func() {
		relayDone <- outbox.NewRelay(testPool, outbox.NewJetStreamPublisher(testNATS.JS), discard, outbox.Options{}).Run(relayCtx)
	}()
	t.Cleanup(func() {
		stopRelay()
		if err := <-relayDone; err != nil {
			t.Errorf("relay Run: %v", err)
		}
	})

	svc := booking.NewService(booking.NewPostgresStore(testPool), 10*time.Minute)
	p, err := svc.CreateProvider(t.Context(), "Trace", "UTC")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = svc.SetAvailability(t.Context(), p.ID, []availability.Rule{
		{Weekday: time.Monday, Start: 0, End: availability.EndOfDay},
	}); err != nil {
		t.Fatal(err)
	}

	// Stand-in for the HTTP request span otelhttp starts in the api.
	ctx, root := otel.Tracer("test").Start(t.Context(), "POST /v1/bookings")
	_, err = svc.Hold(ctx, booking.HoldRequest{
		ProviderID: p.ID, CustomerID: uuid.New(), Start: time.Date(2030, 5, 6, 10, 0, 0, 0, time.UTC), Duration: time.Hour,
	})
	root.End()
	if err != nil {
		t.Fatal(err)
	}
	traceID := root.SpanContext().TraceID()

	inTrace := func() map[string]sdktrace.ReadOnlySpan {
		spans := map[string]sdktrace.ReadOnlySpan{}
		for _, s := range rec.Ended() {
			if s.SpanContext().TraceID() == traceID {
				spans[s.Name()] = s
			}
		}
		return spans
	}
	// The process span ends after the email span (it also covers the ack).
	eventually(t, "the consumer's spans in the request's trace", func() bool {
		spans := inTrace()
		_, sent := spans["send email"]
		_, processed := spans["process booking.held.v1"]
		return sent && processed
	})

	spans := inTrace()
	parentOf := func(name string) trace.SpanID {
		s, ok := spans[name]
		if !ok {
			t.Fatalf("no %q span in the trace; got %v", name, keys(spans))
		}
		return s.Parent().SpanID()
	}
	chain := []struct{ child, parent string }{
		{"InsertHold", "POST /v1/bookings"}, // SQL, via otelpgx, named after the sqlc query
		{"publish booking.held.v1", "POST /v1/bookings"},
		{"process booking.held.v1", "publish booking.held.v1"},
		{"send email", "process booking.held.v1"},
	}
	for _, c := range chain {
		if got, want := parentOf(c.child), spans[c.parent].SpanContext().SpanID(); got != want {
			t.Errorf("parent of %q = %s, want %q (%s)", c.child, got, c.parent, want)
		}
	}
	if spans["publish booking.held.v1"].SpanKind() != trace.SpanKindProducer ||
		spans["process booking.held.v1"].SpanKind() != trace.SpanKindConsumer {
		t.Error("publish/process spans must be producer/consumer kind")
	}
}

// spanRecorder installs a recording tracer provider once per test process.
// Package-level tracers (otel.Tracer at init) bind to the first provider ever
// set, so a second provider would not see their spans (e.g. with -count=2).
// Each run filters the recorded spans by its own trace ID.
var spanRecorder = sync.OnceValue(func() *tracetest.SpanRecorder {
	rec := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	otel.SetTextMapPropagator(propagation.TraceContext{})
	return rec
})

func keys(m map[string]sdktrace.ReadOnlySpan) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}
