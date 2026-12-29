package gospice

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc/metadata"
)

// A call's ctx bounds everything the call does. When the runtime no longer
// recognises the session, SqlWithParams reopens its connection, which
// handshakes again; a runtime that stalls on that handshake must not hold the
// call past its deadline.
func TestSqlWithParamsHonoursItsDeadlineWhileReconnecting(t *testing.T) {
	f := newSessionFixture(t, newSessionTestServer(), WithApiKey(sessionTestAPIKey))
	f.spice.SetMaxRetries(0)

	gate := make(chan struct{})
	t.Cleanup(func() { close(gate) })
	f.srv.mu.Lock()
	f.srv.gate = gate
	f.srv.mu.Unlock()
	f.srv.expireSessions()

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	done := make(chan error, 1)
	go func() {
		rdr, err := f.spice.SqlWithParams(ctx, "SELECT $1", int64(1))
		if err == nil {
			rdr.Release()
		}
		done <- err
	}()

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("SqlWithParams succeeded against a runtime that never answered the handshake")
		}
		if ctx.Err() == nil {
			t.Fatalf("SqlWithParams failed before its deadline: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("SqlWithParams was still blocked 10s after a 500ms deadline")
	}
}

// The connection SqlWithParams opens is shared by every later caller, so the
// open takes the caller's deadline and nothing else: outgoing metadata on the
// caller's ctx must not become the connection's credential.
func TestSqlWithParamsOpensWithoutTheCallersMetadata(t *testing.T) {
	f := newSessionFixture(t, newSessionTestServer(), WithApiKey(sessionTestAPIKey))
	f.spice.SetMaxRetries(0)
	f.srv.expireSessions()
	f.srv.mu.Lock()
	f.srv.sessions["caller-a"] = true
	f.srv.mu.Unlock()

	// The test server prepares no statements, so both calls end in an error
	// after their requests are sent; only the requests matter here.
	callerA := metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer caller-a")
	if rdr, err := f.spice.SqlWithParams(callerA, "SELECT $1", int64(1)); err == nil {
		rdr.Release()
	}
	before := len(f.seen("DoAction"))

	if rdr, err := f.spice.SqlWithParams(context.Background(), "SELECT $1", int64(1)); err == nil {
		rdr.Release()
	}

	later := f.seen("DoAction")[before:]
	if len(later) == 0 {
		t.Fatal("the second call sent no request")
	}
	for _, r := range later {
		if r.authorization == "Bearer caller-a" {
			t.Fatalf("a later caller's %s was sent with the first caller's authorization", r.rpc)
		}
	}
}
