package gospice

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

func statusServer(t *testing.T, traceparent *string) *SpiceClient {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if traceparent != nil {
			*traceparent = r.Header.Get("traceparent")
		}
		_, _ = w.Write([]byte(`[]`))
	}))
	t.Cleanup(srv.Close)

	spice := NewSpiceClient()
	t.Cleanup(func() { _ = spice.Close() })
	if err := WithHttpAddress(srv.URL)(spice); err != nil {
		t.Fatalf("error setting http address: %v", err)
	}
	return spice
}

func restoreGlobalTracing(t *testing.T) {
	t.Helper()
	provider := otel.GetTracerProvider()
	t.Cleanup(func() { otel.SetTracerProvider(provider) })
}

func TestHttpCallLeavesNoSpanOpen(t *testing.T) {
	restoreGlobalTracing(t)
	recorder := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder)))

	spice := statusServer(t, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	const calls = 5
	for i := 0; i < calls; i++ {
		if _, err := spice.RuntimeStatus(ctx); err != nil {
			t.Fatalf("call failed: %v", err)
		}
	}

	var started []string
	for _, span := range recorder.Started() {
		started = append(started, span.Name())
	}
	if len(started) != calls || len(recorder.Ended()) != calls {
		t.Errorf("%d calls started %d spans and ended %d, want %d of each: started %v",
			calls, len(started), len(recorder.Ended()), calls, started)
	}
}

func TestGetOrCreateTracerStartsNoSpan(t *testing.T) {
	restoreGlobalTracing(t)
	recorder := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder)))

	_ = GetOrCreateTracer("github.com/spiceai/gospice")

	if started := recorder.Started(); len(started) != 0 {
		t.Errorf("got %d started spans, want 0: first is %q", len(started), started[0].Name())
	}
}

func TestHttpCallTracesWithoutATracerProvider(t *testing.T) {
	parent := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    trace.TraceID{1},
		SpanID:     trace.SpanID{2},
		TraceFlags: trace.FlagsSampled,
		Remote:     true,
	})
	tests := []struct {
		name string
		ctx  context.Context
	}{
		{"no parent span", context.Background()},
		{"parent span", trace.ContextWithSpanContext(context.Background(), parent)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			restoreGlobalTracing(t)
			otel.SetTracerProvider(noop.NewTracerProvider())

			var traceparent string
			spice := statusServer(t, &traceparent)
			ctx, cancel := context.WithTimeout(tt.ctx, 5*time.Second)
			defer cancel()
			if _, err := spice.RuntimeStatus(ctx); err != nil {
				t.Fatalf("call failed: %v", err)
			}

			fields := strings.Split(traceparent, "-")
			if len(fields) != 4 {
				t.Fatalf("got traceparent %q, want a W3C trace context", traceparent)
			}
			if fields[2] == parent.SpanID().String() {
				t.Errorf("got the parent's span ID %s, want a span for the call", fields[2])
			}
			if trace.SpanContextFromContext(tt.ctx).IsValid() && fields[1] != parent.TraceID().String() {
				t.Errorf("got trace ID %s, want the parent's %s", fields[1], parent.TraceID())
			}
		})
	}
}
