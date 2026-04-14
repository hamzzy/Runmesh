package tracing

import (
	"context"
	"fmt"
	"os"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.24.0"
	"go.opentelemetry.io/otel/trace"
)

var globalTracer trace.Tracer

// Init initialises the OpenTelemetry SDK and returns a shutdown function.
// Call once at startup; defer the returned function for clean flush on exit.
func Init(ctx context.Context) (shutdown func(context.Context) error, err error) {
	endpoint    := getEnv("OTEL_EXPORTER_OTLP_ENDPOINT", "localhost:4318")
	serviceName := getEnv("OTEL_SERVICE_NAME", "runtime-fabric-control-plane")

	exporter, err := otlptracehttp.New(ctx,
		otlptracehttp.WithEndpoint(endpoint),
		otlptracehttp.WithInsecure(),
	)
	if err != nil {
		return nil, fmt.Errorf("OTLP exporter: %w", err)
	}

	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exporter),
		sdktrace.WithResource(resource.NewWithAttributes(
			semconv.SchemaURL,
			semconv.ServiceNameKey.String(serviceName),
		)),
	)
	otel.SetTracerProvider(tp)
	globalTracer = otel.Tracer("runtime-fabric")

	fmt.Printf("[tracing] initialised  service=%s  endpoint=%s\n", serviceName, endpoint)
	return tp.Shutdown, nil
}

// Start begins a new span.  Safe to call before Init (returns a no-op span).
func Start(ctx context.Context, operationName string) (context.Context, trace.Span) {
	if globalTracer == nil {
		return ctx, trace.SpanFromContext(ctx)
	}
	return globalTracer.Start(ctx, operationName)
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
