package gospice

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func TestHttpCallsEndTheirSpan(t *testing.T) {
	calls := []struct {
		name string
		body string
		call func(ctx context.Context, c *SpiceClient) error
	}{
		{"RuntimeStatus", `[]`, func(ctx context.Context, c *SpiceClient) error {
			_, err := c.RuntimeStatus(ctx)
			return err
		}},
		{"RefreshDataset", `{}`, func(ctx context.Context, c *SpiceClient) error {
			return c.RefreshDataset(ctx, "orders", nil)
		}},
		{"ListActiveQueries", `{"queries":[]}`, func(ctx context.Context, c *SpiceClient) error {
			_, err := c.ListActiveQueries(ctx)
			return err
		}},
		{"CancelActiveQuery", `{"status":"cancelled"}`, func(ctx context.Context, c *SpiceClient) error {
			return c.CancelActiveQuery(ctx, "0195b3a1-7c4e-7d2a-9f10-3b6d2c8e4a11")
		}},
		{"Search", `{"results":[],"duration_ms":1}`, func(ctx context.Context, c *SpiceClient) error {
			_, err := c.Search(ctx, &SearchRequest{Text: "q", Datasets: []string{"orders"}})
			return err
		}},
		{"Nsql", `{}`, func(ctx context.Context, c *SpiceClient) error {
			_, err := c.Nsql(ctx, &NsqlRequest{Query: "how many orders"})
			return err
		}},
	}

	for _, status := range []int{http.StatusOK, http.StatusInternalServerError} {
		for _, tt := range calls {
			t.Run(tt.name+" "+http.StatusText(status), func(t *testing.T) {
				recorder := tracetest.NewSpanRecorder()
				previous := otel.GetTracerProvider()
				otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder)))
				defer otel.SetTracerProvider(previous)

				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					code := status
					if code == http.StatusOK && tt.name == "RefreshDataset" {
						code = http.StatusCreated
					}
					w.WriteHeader(code)
					_, _ = w.Write([]byte(tt.body))
				}))
				defer srv.Close()

				spice := NewSpiceClient()
				defer func() { _ = spice.Close() }()
				if err := WithHttpAddress(srv.URL)(spice); err != nil {
					t.Fatalf("error setting http address: %v", err)
				}

				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				err := tt.call(ctx, spice)
				if status == http.StatusOK && err != nil {
					t.Fatalf("call failed: %v", err)
				}
				if status != http.StatusOK && err == nil {
					t.Fatal("call should fail on a 500")
				}

				ended := 0
				for _, span := range recorder.Ended() {
					if span.Name() == tt.name {
						ended++
					}
				}
				if ended != 1 {
					t.Errorf("got %d ended spans named %q, want 1", ended, tt.name)
				}
			})
		}
	}
}
