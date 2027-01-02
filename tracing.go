package gospice

import (
	"context"
	"net/http"
	"sync"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

// GetOrCreateTracer returns a tracer on the global tracer provider. When that
// provider is a no-op, the first span started sets a new global provider and
// propagator, and the span is started on it instead.
func GetOrCreateTracer(traceName string) trace.Tracer {
	return globalTracer{name: traceName}
}

type globalTracer struct {
	noop.Tracer
	name string
}

var tracerProviderMu sync.Mutex

func (t globalTracer) Start(ctx context.Context, spanName string, opts ...trace.SpanStartOption) (context.Context, trace.Span) {
	if spanCtx, span := otel.Tracer(t.name).Start(ctx, spanName, opts...); startedSpan(ctx, span) {
		return spanCtx, span
	}

	tracerProviderMu.Lock()
	defer tracerProviderMu.Unlock()
	if spanCtx, span := otel.Tracer(t.name).Start(ctx, spanName, opts...); startedSpan(ctx, span) {
		return spanCtx, span
	}
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}))
	otel.SetTracerProvider(sdktrace.NewTracerProvider())
	return otel.Tracer(t.name).Start(ctx, spanName, opts...)
}

// startedSpan reports whether span is a new span rather than the one a no-op
// tracer hands back: no span at all, or the span ctx already carried.
func startedSpan(ctx context.Context, span trace.Span) bool {
	spanContext := span.SpanContext()
	return spanContext.IsValid() && spanContext.SpanID() != trace.SpanContextFromContext(ctx).SpanID()
}

func (c *SpiceClient) tracer() trace.Tracer {
	return GetOrCreateTracer("github.com/spiceai/gospice")
}

// traceHttpRequest starts a span for an HTTP call and injects it into the
// request's headers. The caller ends the span once it has read the response.
func (c *SpiceClient) traceHttpRequest(ctx context.Context, spanName string, req *http.Request) (context.Context, trace.Span) {
	ctx, span := c.tracer().Start(ctx, spanName)
	otel.GetTextMapPropagator().Inject(ctx, propagation.HeaderCarrier(req.Header))
	return ctx, span
}
