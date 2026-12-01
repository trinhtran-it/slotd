// Package telemetry sets up OpenTelemetry tracing and serves the private admin
// endpoints (Prometheus metrics, pprof).
//
// Tracing exports OTLP over HTTP. The exporter reads the standard OTEL_*
// environment variables (OTEL_EXPORTER_OTLP_ENDPOINT, …) and the SDK reads
// OTEL_TRACES_SAMPLER / OTEL_TRACES_SAMPLER_ARG, so sampling can be lowered for
// load tests without a code change. The default samples every trace.
package telemetry

import (
	"context"
	"errors"
	"fmt"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.40.0"
)

// Setup installs the global W3C trace-context propagator and, if export is
// true, a tracer provider exporting spans for service. Without export, spans
// are not recorded, but incoming trace context is still propagated (so a
// traced caller's trace continues through the services that do export).
//
// shutdown flushes buffered spans; call it before the process exits.
func Setup(ctx context.Context, service string, export bool) (shutdown func(context.Context) error, err error) {
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}))
	if !export {
		return func(context.Context) error { return nil }, nil
	}

	exp, err := otlptracehttp.New(ctx)
	if err != nil {
		return nil, fmt.Errorf("otlp exporter: %w", err)
	}
	res, err := resource.New(ctx,
		resource.WithAttributes(semconv.ServiceName(service)),
		resource.WithFromEnv(), // OTEL_RESOURCE_ATTRIBUTES, OTEL_SERVICE_NAME
		resource.WithTelemetrySDK(),
	)
	if err != nil && !errors.Is(err, resource.ErrPartialResource) {
		return nil, fmt.Errorf("otel resource: %w", err)
	}
	tp := sdktrace.NewTracerProvider(sdktrace.WithBatcher(exp), sdktrace.WithResource(res))
	otel.SetTracerProvider(tp)
	return tp.Shutdown, nil
}
