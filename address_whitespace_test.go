package gospice

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// An address read from a file or a secret often ends with a line break.
var addressPaddings = []struct{ name, format string }{
	{"trailing line break", "%s\n"},
	{"trailing CRLF", "%s\r\n"},
	{"leading space", " %s"},
	{"space after a trailing slash", "%s/ \n"},
}

func TestAddressWhitespaceHttp(t *testing.T) {
	calls := []struct {
		name     string
		wantPath string
		call     func(ctx context.Context, c *SpiceClient) error
	}{
		{"RuntimeStatus", "/v1/status", func(ctx context.Context, c *SpiceClient) error {
			_, err := c.RuntimeStatus(ctx)
			return err
		}},
		{"RefreshDataset", "/v1/datasets/orders/acceleration/refresh", func(ctx context.Context, c *SpiceClient) error {
			return c.RefreshDataset(ctx, "orders", nil)
		}},
		{"IsSpiceReady", "/v1/ready", func(ctx context.Context, c *SpiceClient) error {
			if !c.IsSpiceReady(ctx) {
				return fmt.Errorf("not ready")
			}
			return nil
		}},
	}

	for _, padding := range addressPaddings {
		for _, tt := range calls {
			t.Run(tt.name+" "+padding.name, func(t *testing.T) {
				paths := make(chan string, 1)
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					select {
					case paths <- r.URL.Path:
					default:
					}
					switch tt.name {
					case "RefreshDataset":
						w.WriteHeader(http.StatusCreated)
					case "IsSpiceReady":
						_, _ = w.Write([]byte("ready"))
					default:
						_, _ = w.Write([]byte("[]"))
					}
				}))
				defer srv.Close()

				spice := NewSpiceClient()
				defer func() { _ = spice.Close() }()
				if err := WithHttpAddress(fmt.Sprintf(padding.format, srv.URL))(spice); err != nil {
					t.Fatalf("error setting http address: %v", err)
				}

				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if err := tt.call(ctx, spice); err != nil {
					t.Fatalf("call failed: %v", err)
				}
				if got := <-paths; got != tt.wantPath {
					t.Errorf("got path %q, want %q", got, tt.wantPath)
				}
			})
		}
	}
}

func TestAddressWhitespaceFlight(t *testing.T) {
	for _, padding := range addressPaddings[:3] {
		t.Run(padding.name, func(t *testing.T) {
			address := startSessionTestServer(t, newSessionTestServer())

			spice := NewSpiceClient()
			if err := spice.Init(WithFlightAddress(fmt.Sprintf(padding.format, address)), withCloudAuth(), WithApiKey(sessionTestAPIKey)); err != nil {
				t.Fatalf("Init: %v", err)
			}
			defer func() { _ = spice.Close() }()
			spice.SetMaxRetries(0)

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			rdr, err := spice.Sql(ctx, "SELECT 1")
			if err != nil {
				t.Fatalf("Sql: %v", err)
			}
			rdr.Release()
		})
	}
}

func TestAddressWhitespaceLoadConfig(t *testing.T) {
	t.Setenv("SPICE_LOCAL_HTTP_URL", " http://127.0.0.1:8090/\n")
	t.Setenv("SPICE_LOCAL_FLIGHT_URL", "grpc://127.0.0.1:50051\n")
	config := LoadLocalConfig()
	if config.HttpUrl != "http://127.0.0.1:8090" {
		t.Errorf("got HttpUrl %q, want http://127.0.0.1:8090", config.HttpUrl)
	}
	if config.FlightUrl != "grpc://127.0.0.1:50051" {
		t.Errorf("got FlightUrl %q, want grpc://127.0.0.1:50051", config.FlightUrl)
	}
}
