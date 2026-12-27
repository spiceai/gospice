package gospice

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow/flight"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type slowUnavailableFlight struct {
	flight.BaseFlightServer
	delay time.Duration
	calls atomic.Int32
}

func (s *slowUnavailableFlight) GetFlightInfo(context.Context, *flight.FlightDescriptor) (*flight.FlightInfo, error) {
	s.calls.Add(1)
	time.Sleep(s.delay)
	return nil, status.Error(codes.Unavailable, "unavailable")
}

// SetMaxRetries counts retries, not time: an attempt that takes a while to
// fail is retried as often as one that fails at once.
func TestSetMaxRetriesAppliesToSlowAttempts(t *testing.T) {
	svc := &slowUnavailableFlight{delay: 700 * time.Millisecond}
	srv := flight.NewServerWithMiddleware(nil)
	srv.RegisterFlightService(svc)
	if err := srv.Init("127.0.0.1:0"); err != nil {
		t.Fatalf("start flight server: %v", err)
	}
	go func() { _ = srv.Serve() }()
	t.Cleanup(srv.Shutdown)

	c := NewSpiceClient()
	defer func() { _ = c.Close() }()
	if err := c.Init(WithFlightAddress("grpc://" + srv.Addr().String())); err != nil {
		t.Fatalf("Init: %v", err)
	}

	for _, retries := range []uint{1, 2} {
		c.SetMaxRetries(retries)
		before := svc.calls.Load()
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		_, err := c.Sql(ctx, "SELECT 1")
		cancel()
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("SetMaxRetries(%d): Sql = %v, want Unavailable", retries, err)
		}
		if got, want := svc.calls.Load()-before, int32(retries)+1; got != want {
			t.Fatalf("SetMaxRetries(%d): server saw %d attempts that each took %v, want %d", retries, got, svc.delay, want)
		}
	}
}
