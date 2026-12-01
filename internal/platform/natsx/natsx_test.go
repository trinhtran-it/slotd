package natsx

import (
	"testing"

	"github.com/nats-io/nats.go"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// TestHeaderCarrier_RoundTripsTraceContext: what the publisher injects, the
// consumer extracts, despite NATS headers being case-sensitive.
func TestHeaderCarrier_RoundTripsTraceContext(t *testing.T) {
	sc := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    trace.TraceID{1, 2, 3},
		SpanID:     trace.SpanID{4, 5, 6},
		TraceFlags: trace.FlagsSampled,
	})
	prop := propagation.TraceContext{}
	h := nats.Header{}
	prop.Inject(trace.ContextWithSpanContext(t.Context(), sc), HeaderCarrier(h))
	if h.Get("traceparent") == "" {
		t.Fatalf("traceparent not set: %v", h)
	}

	got := trace.SpanContextFromContext(prop.Extract(t.Context(), HeaderCarrier(h)))
	if got.TraceID() != sc.TraceID() || got.SpanID() != sc.SpanID() || !got.IsRemote() {
		t.Fatalf("extracted %v, want %v", got, sc)
	}
}
