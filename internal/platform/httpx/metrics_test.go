package httpx

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func sampleCount(t *testing.T, labels ...string) uint64 {
	t.Helper()
	var m dto.Metric
	if err := requestDuration.WithLabelValues(labels...).(prometheus.Histogram).Write(&m); err != nil {
		t.Fatal(err)
	}
	return m.GetHistogram().GetSampleCount()
}

func TestMetrics_LabelsByRoutePatternAndNamesSpan(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/bookings/{id}", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusTeapot) })
	h := Metrics(mux)

	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	ctx, span := tp.Tracer("test").Start(t.Context(), "http.server")
	seriesBefore := testutil.CollectAndCount(requestDuration)

	for _, path := range []string{"/v1/bookings/a", "/v1/bookings/b", "/nope"} {
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequestWithContext(ctx, http.MethodGet, path, nil))
	}
	span.End()

	// Two different IDs land in one series: the label is the pattern, not the path.
	if got := sampleCount(t, "GET", "GET /v1/bookings/{id}", "418"); got != 2 {
		t.Fatalf("observations for the route = %d, want 2", got)
	}
	if got := sampleCount(t, "GET", "unmatched", "404"); got != 1 {
		t.Fatalf("observations for unmatched = %d, want 1", got)
	}
	if got := testutil.CollectAndCount(requestDuration) - seriesBefore; got != 2 {
		t.Fatalf("new series = %d, want 2", got)
	}
	if name := rec.Ended()[0].Name(); name != "GET /v1/bookings/{id}" {
		t.Fatalf("span name = %q, want the route pattern", name)
	}
}
