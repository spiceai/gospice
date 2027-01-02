package gospice

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow/flight"
)

// Close "closes the SpiceClient and cleans up resources", so a call made on a
// closed client has no connection to use: it returns an error saying so, and
// opens no connection of its own.
func TestClosedClientRefusesFlightCalls(t *testing.T) {
	flightLis := listenCounting(t)
	fs := flight.NewServerWithMiddleware(nil)
	fs.InitListener(flightLis)
	fs.RegisterFlightService(&flight.BaseFlightServer{})
	go func() { _ = fs.Serve() }()
	t.Cleanup(fs.Shutdown)

	spice := NewSpiceClient()
	spice.SetMaxRetries(0)
	opts := []SpiceClientModifier{
		WithFlightAddress("grpc://" + flightLis.Addr().String()),
		WithHttpAddress("http://127.0.0.1:1"),
	}
	if err := spice.Init(opts...); err != nil {
		t.Fatalf("error initializing SpiceClient: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	job := &AsyncQuery{client: spice, queryID: "00000000-0000-0000-0000-000000000000"}
	calls := []struct {
		name string
		call func() error
	}{
		{"Sql", func() error {
			rdr, err := spice.Sql(ctx, "SELECT 1")
			if err == nil {
				rdr.Release()
			}
			return err
		}},
		{"SqlWithParams", func() error {
			rdr, err := spice.SqlWithParams(ctx, "SELECT $1", int64(1))
			if err == nil {
				rdr.Release()
			}
			return err
		}},
		{"Query", func() error {
			_, err := spice.Query(ctx, "SELECT 1")
			return err
		}},
		{"QueryWithParams", func() error {
			_, err := spice.QueryWithParams(ctx, "SELECT $1", int64(1))
			return err
		}},
		{"AsyncQuery.Status", func() error {
			_, err := job.Status(ctx)
			return err
		}},
		{"AsyncQuery.Wait", func() error {
			_, err := job.Wait(ctx)
			return err
		}},
		{"AsyncQuery.Results", func() error {
			rdr, err := job.Results(ctx)
			if err == nil {
				rdr.Release()
			}
			return err
		}},
		{"AsyncQuery.Cancel", func() error {
			return job.Cancel(ctx)
		}},
	}
	// A panic in the call is reported as the call's error.
	run := func(call func() error) (err error) {
		defer func() {
			if r := recover(); r != nil {
				err = fmt.Errorf("panic: %v", r)
			}
		}()
		return call()
	}

	// The stub serves no query, so on an open client each call reaches it and
	// fails with its answer.
	for _, tc := range calls {
		if err := run(tc.call); err == nil || strings.Contains(err.Error(), "closed") || strings.Contains(err.Error(), "panic") {
			t.Fatalf("%s on an open client = %v, want the stub's error", tc.name, err)
		}
	}

	if err := spice.Close(); err != nil {
		t.Fatalf("error closing SpiceClient: %v", err)
	}
	awaitOpenConnections(t, "after Close", flightLis, 0)

	for _, tc := range calls {
		t.Run(tc.name, func(t *testing.T) {
			err := run(tc.call)
			if err == nil || !strings.Contains(err.Error(), "SpiceClient is closed") {
				t.Errorf("%s on a closed client = %v, want an error saying the SpiceClient is closed", tc.name, err)
			}
		})
	}
	awaitOpenConnections(t, "after the calls on the closed client", flightLis, 0)

	if err := spice.Close(); err != nil {
		t.Errorf("closing a closed SpiceClient = %v, want nil", err)
	}

	if err := spice.Init(opts...); err != nil {
		t.Fatalf("error initializing the closed SpiceClient again: %v", err)
	}
	for _, tc := range calls {
		if err := run(tc.call); err == nil || strings.Contains(err.Error(), "closed") || strings.Contains(err.Error(), "panic") {
			t.Errorf("%s after Init on a closed client = %v, want the stub's error", tc.name, err)
		}
	}
	if err := spice.Close(); err != nil {
		t.Errorf("error closing the SpiceClient a second time round: %v", err)
	}
	awaitOpenConnections(t, "after the last Close", flightLis, 0)
}
