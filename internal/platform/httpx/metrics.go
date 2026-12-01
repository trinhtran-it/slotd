package httpx

import (
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// requestDuration is the HTTP latency histogram. Labels are the matched route
// pattern (not the raw path) so cardinality stays bounded.
var requestDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
	Name:    "http_server_request_duration_seconds",
	Help:    "HTTP request latency by method, route pattern and status code.",
	Buckets: []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5},
}, []string{"method", "route", "code"})

// Metrics records request latency per route, and renames the request's span
// (started by otelhttp before routing, so without the route) to the route
// pattern, e.g. "POST /v1/bookings".
//
// It reads r.Pattern after the handler ran: the mux sets it on the request it
// receives, so no middleware between this one and the mux may replace r.
func Metrics(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)

		route := r.Pattern
		if route == "" {
			route = "unmatched"
		} else if span := trace.SpanFromContext(r.Context()); span.IsRecording() {
			span.SetName(route)
			span.SetAttributes(attribute.String("http.route", route))
		}
		requestDuration.WithLabelValues(r.Method, route, strconv.Itoa(rec.status)).
			Observe(time.Since(start).Seconds())
	})
}
