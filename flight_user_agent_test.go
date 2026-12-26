package gospice

import (
	"context"
	"strings"
	"sync"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/flight"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type userAgentFlightServer struct {
	flight.BaseFlightServer

	mu   sync.Mutex
	seen map[string][]string
}

func (s *userAgentFlightServer) record(ctx context.Context, rpc string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.seen[rpc] = append(s.seen[rpc], header(ctx, "user-agent"))
}

func (s *userAgentFlightServer) userAgents(rpc string) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.seen[rpc]...)
}

func (s *userAgentFlightServer) GetFlightInfo(ctx context.Context, _ *flight.FlightDescriptor) (*flight.FlightInfo, error) {
	s.record(ctx, "GetFlightInfo")
	return nil, status.Error(codes.InvalidArgument, "no such table")
}

func (s *userAgentFlightServer) DoAction(action *flight.Action, stream flight.FlightService_DoActionServer) error {
	s.record(stream.Context(), "DoAction "+action.Type)
	if action.Type == actionSubmitAsyncQuery {
		return stream.Send(&flight.Result{Body: []byte(`{"query_id":"q-1","status":"PENDING"}`)})
	}
	return status.Error(codes.InvalidArgument, "no such table")
}

func startUserAgentFlightServer(t *testing.T) (*userAgentFlightServer, string) {
	t.Helper()

	srv := &userAgentFlightServer{seen: make(map[string][]string)}
	fs := flight.NewServerWithMiddleware(nil)
	if err := fs.Init("127.0.0.1:0"); err != nil {
		t.Fatalf("error starting test flight server: %v", err)
	}
	fs.RegisterFlightService(srv)
	go func() {
		_ = fs.Serve()
	}()
	t.Cleanup(fs.Shutdown)

	return srv, "grpc://" + fs.Addr().String()
}

func TestFlightRequestsCarryUserAgent(t *testing.T) {
	tests := []struct {
		name string
		opts []SpiceClientModifier
		want string
	}{
		{name: "default", want: GetSpiceUserAgent()},
		{
			name: "custom",
			opts: []SpiceClientModifier{WithUserAgent("my-app/1.0")},
			want: "my-app/1.0 " + GetSpiceUserAgent(),
		},
	}

	calls := []struct {
		rpc  string
		call func(ctx context.Context, spice *SpiceClient)
	}{
		{rpc: "GetFlightInfo", call: func(ctx context.Context, spice *SpiceClient) {
			_, _ = spice.Sql(ctx, "SELECT 1")
		}},
		{rpc: "DoAction " + actionSubmitAsyncQuery, call: func(ctx context.Context, spice *SpiceClient) {
			_, _ = spice.Query(ctx, "SELECT 1")
		}},
		{rpc: "DoAction CreatePreparedStatement", call: func(ctx context.Context, spice *SpiceClient) {
			_, _ = spice.SqlWithParams(ctx, "SELECT $1", 1)
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv, addr := startUserAgentFlightServer(t)

			spice := NewSpiceClient()
			spice.SetMaxRetries(0)
			if err := spice.Init(append([]SpiceClientModifier{WithFlightAddress(addr)}, tt.opts...)...); err != nil {
				t.Fatalf("error initializing SpiceClient: %v", err)
			}
			t.Cleanup(func() { _ = spice.Close() })

			for _, c := range calls {
				c.call(context.Background(), spice)

				seen := srv.userAgents(c.rpc)
				if len(seen) == 0 {
					t.Errorf("%s: the server received no such request", c.rpc)
					continue
				}
				for _, got := range seen {
					if !strings.HasPrefix(got, tt.want+" ") {
						t.Errorf("%s: user-agent = %q, want it to start with %q", c.rpc, got, tt.want)
					}
				}
			}
		})
	}
}
