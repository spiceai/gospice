package gospice

import (
	"context"
	"testing"
	"time"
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
