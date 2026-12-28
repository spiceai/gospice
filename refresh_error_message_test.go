package gospice

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// The bodies are the ones the runtime's refresh handler sends:
// https://github.com/spiceai/spiceai/blob/trunk/crates/runtime-http/src/v1/datasets.rs
func TestRefreshDatasetErrorCarriesTheRuntimeMessage(t *testing.T) {
	tests := []struct {
		name    string
		status  int
		message string
	}{
		{name: "not found", status: http.StatusNotFound, message: "Dataset taxi_trips not found"},
		{name: "not accelerated", status: http.StatusBadRequest, message: "Dataset taxi_trips does not have acceleration enabled"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tt.status)
				_, _ = w.Write([]byte(`{"message":"` + tt.message + `"}`))
			}))
			t.Cleanup(server.Close)

			spice := NewSpiceClient()
			t.Cleanup(func() { _ = spice.Close() })
			if err := WithHttpAddress(server.URL)(spice); err != nil {
				t.Fatalf("error setting http address: %v", err)
			}

			err := spice.RefreshDataset(context.Background(), "taxi_trips", nil)
			if err == nil {
				t.Fatalf("expected an error from status %d", tt.status)
			}
			if !strings.HasSuffix(err.Error(), ": "+tt.message) {
				t.Errorf("error should end with the runtime's message %q; got %q", tt.message, err.Error())
			}
			if strings.Contains(err.Error(), `{"message"`) {
				t.Errorf("error should not carry the JSON envelope; got %q", err.Error())
			}
		})
	}
}

func TestErrorMessageFromBodyUnwrapsMessage(t *testing.T) {
	tests := []struct {
		name string
		body string
		want string
	}{
		{
			name: "JSON message is unwrapped",
			body: `{"message":"Dataset taxi_trips not found"}`,
			want: "Dataset taxi_trips not found",
		},
		{
			name: "error wins over message",
			body: `{"error":"No data sources provided","message":"ignored"}`,
			want: "No data sources provided",
		},
		{
			name: "a message that is not a string falls back to the raw body",
			body: `{"message":{"role":"assistant"}}`,
			want: `{"message":{"role":"assistant"}}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := errorMessageFromBody([]byte(tt.body)); got != tt.want {
				t.Errorf("errorMessageFromBody() = %q, want %q", got, tt.want)
			}
		})
	}
}
