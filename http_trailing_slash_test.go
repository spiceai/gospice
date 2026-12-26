package gospice

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// A Spice runtime answers 404 to a path that begins with two slashes, so the
// stub does the same.
func TestHttpAddressWithTrailingSlash(t *testing.T) {
	calls := []struct {
		name     string
		wantPath string
		body     string
		call     func(ctx context.Context, c *SpiceClient) error
	}{
		{"RuntimeStatus", "/v1/status", `[]`, func(ctx context.Context, c *SpiceClient) error {
			_, err := c.RuntimeStatus(ctx)
			return err
		}},
		{"RefreshDataset", "/v1/datasets/orders/acceleration/refresh", `{}`, func(ctx context.Context, c *SpiceClient) error {
			return c.RefreshDataset(ctx, "orders", nil)
		}},
		{"ListActiveQueries", "/v1/sql/active", `{"queries":[]}`, func(ctx context.Context, c *SpiceClient) error {
			_, err := c.ListActiveQueries(ctx)
			return err
		}},
		{"Search", "/v1/search", `{"results":[],"duration_ms":1}`, func(ctx context.Context, c *SpiceClient) error {
			_, err := c.Search(ctx, &SearchRequest{Text: "q", Datasets: []string{"orders"}})
			return err
		}},
		{"IsSpiceHealthy", "/health", `ok`, func(ctx context.Context, c *SpiceClient) error {
			if !c.IsSpiceHealthy(ctx) {
				return context.DeadlineExceeded
			}
			return nil
		}},
		{"IsSpiceReady", "/v1/ready", `ready`, func(ctx context.Context, c *SpiceClient) error {
			if !c.IsSpiceReady(ctx) {
				return context.DeadlineExceeded
			}
			return nil
		}},
	}

	for _, address := range []string{"", "/", "//"} {
		for _, tt := range calls {
			t.Run(tt.name+" suffix="+address, func(t *testing.T) {
				var mu sync.Mutex
				var paths []string
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					mu.Lock()
					paths = append(paths, r.URL.Path)
					mu.Unlock()
					if strings.HasPrefix(r.URL.Path, "//") {
						http.NotFound(w, r)
						return
					}
					if tt.name == "RefreshDataset" {
						w.WriteHeader(http.StatusCreated)
					}
					_, _ = w.Write([]byte(tt.body))
				}))
				defer srv.Close()

				spice := NewSpiceClient()
				defer func() { _ = spice.Close() }()
				if err := WithHttpAddress(srv.URL + address)(spice); err != nil {
					t.Fatalf("error setting http address: %v", err)
				}

				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if err := tt.call(ctx, spice); err != nil {
					t.Errorf("call failed: %v", err)
				}

				mu.Lock()
				defer mu.Unlock()
				if len(paths) == 0 {
					t.Fatal("no request reached the server")
				}
				if paths[0] != tt.wantPath {
					t.Errorf("got path %q, want %q", paths[0], tt.wantPath)
				}
			})
		}
	}
}

func TestLoadConfigTrimsTrailingSlash(t *testing.T) {
	t.Setenv("SPICE_LOCAL_HTTP_URL", "http://127.0.0.1:8090/")
	if got := LoadLocalConfig().HttpUrl; got != "http://127.0.0.1:8090" {
		t.Errorf("got %q, want http://127.0.0.1:8090", got)
	}
}
