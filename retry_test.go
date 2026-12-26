package gospice

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/cenkalti/backoff/v4"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type unavailableFlight struct {
	flight.BaseFlightServer
	calls atomic.Int32
}

func (s *unavailableFlight) GetFlightInfo(context.Context, *flight.FlightDescriptor) (*flight.FlightInfo, error) {
	s.calls.Add(1)
	return nil, status.Error(codes.Unavailable, "unavailable")
}

func TestWithRetriesUnwrapsPermanentWhenDisabled(t *testing.T) {
	c := NewSpiceClient()
	c.SetMaxRetries(0)
	inner := errors.New("not retryable")
	err := c.withRetries(context.Background(), func() error {
		return backoff.Permanent(inner)
	})
	if !errors.Is(err, inner) {
		t.Fatalf("withRetries() = %v, want unwrapped %v", err, inner)
	}
	var permanent *backoff.PermanentError
	if errors.As(err, &permanent) {
		t.Fatalf("withRetries leaked *backoff.PermanentError: %v", err)
	}
}

func TestSetMaxRetriesZeroInitSucceeds(t *testing.T) {
	c := NewSpiceClient()
	defer func() { _ = c.Close() }()
	c.SetMaxRetries(0)
	if err := c.Init(WithFlightAddress("grpc://127.0.0.1:1")); err != nil {
		t.Fatalf("SetMaxRetries(0) + Init: %v", err)
	}
}

func TestSetMaxRetriesZeroAttemptsOnce(t *testing.T) {
	svc := &unavailableFlight{}
	srv := flight.NewServerWithMiddleware(nil)
	srv.RegisterFlightService(svc)
	if err := srv.Init("127.0.0.1:0"); err != nil {
		t.Fatalf("start flight server: %v", err)
	}
	go func() { _ = srv.Serve() }()
	t.Cleanup(srv.Shutdown)

	c := NewSpiceClient()
	defer func() { _ = c.Close() }()
	c.SetMaxRetries(0)
	addr := "grpc://" + srv.Addr().String()
	if err := c.Init(WithFlightAddress(addr)); err != nil {
		t.Fatalf("SetMaxRetries(0) + Init(%s): %v", addr, err)
	}

	before := svc.calls.Load()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := c.Sql(ctx, "SELECT 1")
	if err == nil {
		t.Fatal("Sql against an unavailable Flight server succeeded, want an error")
	}
	got := svc.calls.Load() - before
	if got != 1 {
		t.Fatalf("GetFlightInfo calls after Sql = %d, want 1 (retries disabled); total=%d init=%d err=%v",
			got, svc.calls.Load(), before, err)
	}
}

// deadFlightAddress returns a grpc:// address on 127.0.0.1 that nothing
// listens on: a port that was just bound and released.
func deadFlightAddress(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return "grpc://" + addr
}

// unreachableBudget bounds how long a call against an unreachable runtime may
// take with the default 3 retries: their backoff adds up to well under 3s.
const unreachableBudget = 5 * time.Second

// An unreachable runtime fails fast with Unavailable after the configured
// retries, whatever the ctx deadline and whether SetMaxRetries was called
// before Init, after it, or not at all. It used to block until the deadline:
// the connection waited for the runtime to become ready.
func TestUnreachableSqlFailsFastWithUnavailable(t *testing.T) {
	for _, tc := range []struct {
		name    string
		before  *uint
		after   *uint
		minTime time.Duration // retries back off, so more than one attempt takes time
	}{
		{name: "default retries", minTime: 100 * time.Millisecond},
		{name: "SetMaxRetries(0) before Init", before: ptr[uint](0)},
		{name: "SetMaxRetries(0) after Init", after: ptr[uint](0)},
		{name: "SetMaxRetries(3) before Init", before: ptr[uint](3), minTime: 100 * time.Millisecond},
		{name: "SetMaxRetries(3) after Init", after: ptr[uint](3), minTime: 100 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := NewSpiceClient()
			defer func() { _ = c.Close() }()
			if tc.before != nil {
				c.SetMaxRetries(*tc.before)
			}
			if err := c.Init(WithFlightAddress(deadFlightAddress(t)), WithHttpAddress("http://127.0.0.1:1")); err != nil {
				t.Fatalf("Init: %v", err)
			}
			if tc.after != nil {
				c.SetMaxRetries(*tc.after)
			}

			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			start := time.Now()
			_, err := c.Sql(ctx, "SELECT 1")
			elapsed := time.Since(start)
			if status.Code(err) != codes.Unavailable {
				t.Fatalf("Sql against an unreachable runtime = %v (code %v), want Unavailable", err, status.Code(err))
			}
			if elapsed > unreachableBudget {
				t.Fatalf("Sql took %v against an unreachable runtime, want under %v", elapsed, unreachableBudget)
			}
			if elapsed < tc.minTime {
				t.Fatalf("Sql returned after %v, want at least %v of retry backoff", elapsed, tc.minTime)
			}
		})
	}
}

func ptr[T any](v T) *T { return &v }

// With context.Background(), as in the README examples, a call against an
// unreachable runtime returns instead of hanging forever.
func TestUnreachableSqlWithBackgroundContextReturns(t *testing.T) {
	c := NewSpiceClient()
	defer func() { _ = c.Close() }()
	if err := c.Init(WithFlightAddress(deadFlightAddress(t)), WithHttpAddress("http://127.0.0.1:1")); err != nil {
		t.Fatalf("Init: %v", err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := c.Sql(context.Background(), "SELECT 1")
		done <- err
	}()
	select {
	case err := <-done:
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("Sql = %v, want Unavailable", err)
		}
	case <-time.After(2 * unreachableBudget):
		t.Fatalf("Sql(context.Background()) against an unreachable runtime has not returned after %v", 2*unreachableBudget)
	}
}

// WithWaitForReady(true) keeps the old behavior for callers that want it: the
// call waits for the runtime instead of failing, until ctx ends.
func TestWaitForReadyWaitsUntilContextEnds(t *testing.T) {
	c := NewSpiceClient()
	defer func() { _ = c.Close() }()
	if err := c.Init(WithFlightAddress(deadFlightAddress(t)), WithHttpAddress("http://127.0.0.1:1"), WithWaitForReady(true)); err != nil {
		t.Fatalf("Init: %v", err)
	}
	const wait = 1500 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), wait)
	defer cancel()
	start := time.Now()
	_, err := c.Sql(ctx, "SELECT 1")
	elapsed := time.Since(start)
	if status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("Sql with WithWaitForReady = %v (code %v), want DeadlineExceeded", err, status.Code(err))
	}
	if elapsed < wait-100*time.Millisecond {
		t.Fatalf("Sql with WithWaitForReady returned after %v, want it to wait about %v", elapsed, wait)
	}
}

// WithWaitForReady(true) lets a call issued before the runtime is up succeed
// once it starts.
func TestWaitForReadySucceedsOnceRuntimeStarts(t *testing.T) {
	addr := deadFlightAddress(t)
	c := NewSpiceClient()
	defer func() { _ = c.Close() }()
	c.SetMaxRetries(0)
	if err := c.Init(WithFlightAddress(addr), WithHttpAddress("http://127.0.0.1:1"), WithWaitForReady(true)); err != nil {
		t.Fatalf("Init: %v", err)
	}

	svc := &unavailableFlight{}
	srv := flight.NewServerWithMiddleware(nil)
	srv.RegisterFlightService(svc)
	go func() {
		time.Sleep(300 * time.Millisecond)
		if err := srv.Init(strings.TrimPrefix(addr, "grpc://")); err != nil {
			t.Errorf("start flight server: %v", err)
			return
		}
		_ = srv.Serve()
	}()
	t.Cleanup(srv.Shutdown)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	_, err := c.Sql(ctx, "SELECT 1")
	// The stand-in server answers Unavailable: reaching it is the point.
	if status.Code(err) != codes.Unavailable || svc.calls.Load() != 1 {
		t.Fatalf("Sql with WithWaitForReady = %v after %d server calls, want the server's Unavailable after 1 call", err, svc.calls.Load())
	}
}

// SetMaxRetries takes effect on the next call even after Init: the server
// sees exactly 1 + maxRetries attempts, with no extra gRPC-level retries
// stacked on top.
func TestSetMaxRetriesAfterInitTakesEffect(t *testing.T) {
	svc := &unavailableFlight{}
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

	for _, retries := range []uint{0, 2, 1} {
		c.SetMaxRetries(retries)
		before := svc.calls.Load()
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		_, err := c.Sql(ctx, "SELECT 1")
		cancel()
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("SetMaxRetries(%d): Sql = %v, want Unavailable", retries, err)
		}
		if got, want := svc.calls.Load()-before, int32(retries)+1; got != want {
			t.Fatalf("SetMaxRetries(%d) after Init: server saw %d attempts, want %d", retries, got, want)
		}
	}
}

// Retrying stops when ctx ends and reports the last attempt's error rather
// than a bare context error.
func TestWithRetriesStopsWhenContextEnds(t *testing.T) {
	c := NewSpiceClient()
	c.SetMaxRetries(100)
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	attemptErr := status.Error(codes.Unavailable, "down")
	start := time.Now()
	err := c.withRetries(ctx, func() error { return attemptErr })
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Fatalf("withRetries ran %v past a 300ms ctx", elapsed)
	}
	if !errors.Is(err, attemptErr) {
		t.Fatalf("withRetries = %v, want the last attempt's error %v", err, attemptErr)
	}
}

// SetMaxRetries may be called while queries run.
func TestSetMaxRetriesConcurrentWithCalls(t *testing.T) {
	c := NewSpiceClient()
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = c.withRetries(context.Background(), func() error { return backoff.Permanent(errors.New("x")) })
		}()
	}
	c.SetMaxRetries(1)
	wg.Wait()
}

// flakyActionFlight fails the first failFirst DoAction calls with Unavailable,
// optionally after sending one result, and then answers "ok".
type flakyActionFlight struct {
	flight.BaseFlightServer
	failFirst   int32
	sendPartial bool
	sendHeader  bool
	calls       atomic.Int32
}

func (s *flakyActionFlight) DoAction(_ *flight.Action, stream flight.FlightService_DoActionServer) error {
	if s.calls.Add(1) <= s.failFirst {
		if s.sendHeader {
			if err := stream.SendHeader(metadata.Pairs("x-accepted", "1")); err != nil {
				return err
			}
		}
		if s.sendPartial {
			if err := stream.Send(&flight.Result{Body: []byte("partial")}); err != nil {
				return err
			}
		}
		return status.Error(codes.Unavailable, "unavailable")
	}
	return stream.Send(&flight.Result{Body: []byte("ok")})
}

func startFlakyActionServer(t *testing.T, svc *flakyActionFlight) string {
	t.Helper()
	srv := flight.NewServerWithMiddleware(nil)
	srv.RegisterFlightService(svc)
	if err := srv.Init("127.0.0.1:0"); err != nil {
		t.Fatalf("start flight server: %v", err)
	}
	go func() { _ = srv.Serve() }()
	t.Cleanup(srv.Shutdown)
	return "grpc://" + srv.Addr().String()
}

// The async query actions (Query, status polling, results, cancel) retry a
// transient failure the same way Sql does, with the retry count read per call.
func TestWithRetriesCoversAsyncActions(t *testing.T) {
	svc := &flakyActionFlight{failFirst: 1}
	c := NewSpiceClient()
	defer func() { _ = c.Close() }()
	c.SetMaxRetries(0)
	if err := c.Init(WithFlightAddress(startFlakyActionServer(t, svc))); err != nil {
		t.Fatalf("Init: %v", err)
	}
	c.SetMaxRetries(3)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	body, err := c.doAction(ctx, actionGetAsyncQueryStatus, getAsyncQueryStatusRequest{QueryID: "q"})
	if err != nil || string(body) != "ok" {
		t.Fatalf("doAction after one Unavailable = %q, %v; want \"ok\" from the retry", body, err)
	}
	if got := svc.calls.Load(); got != 2 {
		t.Fatalf("server saw %d DoAction calls, want 2", got)
	}

	svc.calls.Store(0)
	c.SetMaxRetries(0)
	if _, err := c.doAction(ctx, actionGetAsyncQueryStatus, getAsyncQueryStatusRequest{QueryID: "q"}); status.Code(err) != codes.Unavailable {
		t.Fatalf("doAction with SetMaxRetries(0) = %v, want Unavailable", err)
	}
	if got := svc.calls.Load(); got != 1 {
		t.Fatalf("server saw %d DoAction calls with retries disabled, want 1", got)
	}
}

// An action the runtime has started answering, with response headers or a
// result, is not replayed: a resubmitted query would run twice.
func TestAsyncActionNotRetriedAfterPartialResponse(t *testing.T) {
	for name, svc := range map[string]*flakyActionFlight{
		"headers": {failFirst: 1, sendHeader: true},
		"result":  {failFirst: 1, sendPartial: true},
	} {
		t.Run(name, func(t *testing.T) { testAsyncActionNotRetried(t, svc) })
	}
}

// A request too large for gRPC's retry buffer was never replayed by gRPC, and
// is not replayed now: the runtime may have accepted it before the failure.
func TestLargeAsyncActionNotRetried(t *testing.T) {
	svc := &flakyActionFlight{failFirst: 1}
	c := NewSpiceClient()
	defer func() { _ = c.Close() }()
	if err := c.Init(WithFlightAddress(startFlakyActionServer(t, svc))); err != nil {
		t.Fatalf("Init: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	big := map[string]string{"sql": "SELECT '" + strings.Repeat("x", maxReplayableActionBytes) + "'"}
	if _, err := c.doAction(ctx, actionSubmitAsyncQuery, big); status.Code(err) != codes.Unavailable {
		t.Fatalf("doAction with an oversized request = %v, want the Unavailable it ended with", err)
	}
	if got := svc.calls.Load(); got != 1 {
		t.Fatalf("server saw %d DoAction calls, want 1 (no replay of an oversized request)", got)
	}
}

func testAsyncActionNotRetried(t *testing.T, svc *flakyActionFlight) {
	c := NewSpiceClient()
	defer func() { _ = c.Close() }()
	if err := c.Init(WithFlightAddress(startFlakyActionServer(t, svc))); err != nil {
		t.Fatalf("Init: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := c.doAction(ctx, actionSubmitAsyncQuery, map[string]string{"sql": "SELECT 1"}); status.Code(err) != codes.Unavailable {
		t.Fatalf("doAction after a partial response = %v, want the Unavailable it ended with", err)
	}
	if got := svc.calls.Load(); got != 1 {
		t.Fatalf("server saw %d DoAction calls, want 1 (no replay after a partial response)", got)
	}
}

// failingActionFlight fails every DoAction, the RPC that prepares a
// parameterized statement, with code.
type failingActionFlight struct {
	flight.BaseFlightServer
	code  codes.Code
	calls atomic.Int32
}

func (s *failingActionFlight) DoAction(*flight.Action, flight.FlightService_DoActionServer) error {
	s.calls.Add(1)
	return status.Error(s.code, "action failed")
}

// SqlWithParams retries a transient failure SetMaxRetries times, as Sql does,
// and makes one attempt for a failure that a retry cannot fix.
func TestSetMaxRetriesCoversSqlWithParams(t *testing.T) {
	tests := []struct {
		name       string
		code       codes.Code
		maxRetries *uint
		want       int32
	}{
		{name: "unavailable with default retries", code: codes.Unavailable, want: 1 + defaultMaxRetries},
		{name: "internal with two retries", code: codes.Internal, maxRetries: ptr(uint(2)), want: 3},
		{name: "unavailable with retries disabled", code: codes.Unavailable, maxRetries: ptr(uint(0)), want: 1},
		{name: "invalid argument is not retried", code: codes.InvalidArgument, want: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			svc := &failingActionFlight{code: tt.code}
			srv := flight.NewServerWithMiddleware(nil)
			srv.RegisterFlightService(svc)
			if err := srv.Init("127.0.0.1:0"); err != nil {
				t.Fatalf("start flight server: %v", err)
			}
			go func() { _ = srv.Serve() }()
			t.Cleanup(srv.Shutdown)

			c := NewSpiceClient()
			defer func() { _ = c.Close() }()
			if tt.maxRetries != nil {
				c.SetMaxRetries(*tt.maxRetries)
			}
			if err := c.Init(WithFlightAddress("grpc://" + srv.Addr().String())); err != nil {
				t.Fatalf("Init: %v", err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()

			before := svc.calls.Load()
			_, err := c.SqlWithParams(ctx, "SELECT $1", int64(1))
			if err == nil {
				t.Fatal("SqlWithParams succeeded against a server that fails every prepare")
			}
			var adbcErr adbc.Error
			if !errors.As(err, &adbcErr) || codes.Code(adbcErr.VendorCode) != tt.code {
				t.Errorf("SqlWithParams error = %v, want an adbc.Error carrying %v", err, tt.code)
			}
			if got := svc.calls.Load() - before; got != tt.want {
				t.Errorf("SqlWithParams made %d attempts, want %d: %v", got, tt.want, err)
			}
		})
	}
}
