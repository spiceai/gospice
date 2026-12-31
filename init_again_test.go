package gospice

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow/flight"
)

// countingListener counts the connections it accepted that are still open.
type countingListener struct {
	net.Listener
	open atomic.Int64
}

func (l *countingListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	l.open.Add(1)
	return &countedConn{Conn: conn, closed: sync.OnceFunc(func() { l.open.Add(-1) })}, nil
}

type countedConn struct {
	net.Conn
	closed func()
}

func (c *countedConn) Close() error {
	c.closed()
	return c.Conn.Close()
}

func listenCounting(t *testing.T) *countingListener {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("error listening: %v", err)
	}
	return &countingListener{Listener: lis}
}

func awaitOpenConnections(t *testing.T, what string, lis *countingListener, want int64) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for lis.open.Load() != want && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := lis.open.Load(); got != want {
		t.Errorf("%s: the runtime holds %d open connections from the client, want %d", what, got, want)
	}
}

// Close "closes the SpiceClient and cleans up resources", so a closed client
// holds no connection to the runtime, however many times Init was called.
func TestInitAgainClosesTheConnectionsItReplaces(t *testing.T) {
	flightLis := listenCounting(t)
	fs := flight.NewServerWithMiddleware(nil)
	fs.InitListener(flightLis)
	fs.RegisterFlightService(&flight.BaseFlightServer{})
	go func() { _ = fs.Serve() }()
	t.Cleanup(fs.Shutdown)

	httpLis := listenCounting(t)
	hs := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok"))
	}))
	hs.Listener = httpLis
	hs.Start()
	t.Cleanup(hs.Close)

	spice := NewSpiceClient()
	spice.SetMaxRetries(0)
	opts := []SpiceClientModifier{
		WithFlightAddress("grpc://" + flightLis.Addr().String()),
		WithHttpAddress(hs.URL),
	}

	// The stub serves no query, so Sql and SqlWithParams fail once their
	// request has been answered; only the connections they open matter.
	useEveryConnection := func() {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if rdr, err := spice.Sql(ctx, "SELECT 1"); err == nil {
			rdr.Release()
		}
		if rdr, err := spice.SqlWithParams(ctx, "SELECT $1", int64(1)); err == nil {
			rdr.Release()
		}
		if !spice.IsSpiceHealthy(ctx) {
			t.Fatal("IsSpiceHealthy = false against a stub that answers ok")
		}
	}

	if err := spice.Init(opts...); err != nil {
		t.Fatalf("error initializing SpiceClient: %v", err)
	}
	useEveryConnection()
	flightConns, httpConns := flightLis.open.Load(), httpLis.open.Load()
	if flightConns == 0 || httpConns == 0 {
		t.Fatalf("the calls opened %d Flight and %d HTTP connections, want some of each", flightConns, httpConns)
	}

	if err := spice.Init(opts...); err != nil {
		t.Fatalf("error initializing SpiceClient again: %v", err)
	}
	useEveryConnection()
	awaitOpenConnections(t, "Flight, after the second Init", flightLis, flightConns)
	awaitOpenConnections(t, "HTTP, after the second Init", httpLis, httpConns)

	if err := spice.Close(); err != nil {
		t.Fatalf("error closing SpiceClient: %v", err)
	}
	awaitOpenConnections(t, "Flight, after Close", flightLis, 0)
	awaitOpenConnections(t, "HTTP, after Close", httpLis, 0)
}
