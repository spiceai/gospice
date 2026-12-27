package gospice

import (
	"context"
	"testing"
	"time"
)

// Cancelling one call must not fail another. A caller that joined a handshake
// whose owner then cancelled still has a live context of its own, so it
// handshakes for itself instead of inheriting "context canceled".
func TestAWaiterOutlivesACancelledHandshake(t *testing.T) {
	f := newSessionFixture(t, newSessionTestServer(), WithApiKey(sessionTestAPIKey))

	f.srv.mu.Lock()
	f.srv.entered = make(chan struct{}, 1)
	f.srv.gate = make(chan struct{})
	entered, gate := f.srv.entered, f.srv.gate
	f.srv.mu.Unlock()

	leadCtx, cancelLead := context.WithCancel(context.Background())
	defer cancelLead()
	lead := make(chan error, 1)
	go func() {
		rdr, err := f.spice.Sql(leadCtx, "SELECT 1")
		if err == nil {
			rdr.Release()
		}
		lead <- err
	}()
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the leading call never reached the runtime handshake")
	}

	type result struct {
		rows int
		err  error
	}
	waiter := make(chan result, 1)
	go func() {
		rdr, err := f.spice.Sql(context.Background(), "SELECT 1")
		if err != nil {
			waiter <- result{err: err}
			return
		}
		waiter <- result{rows: countRows(t, rdr)}
	}()
	awaitHandshakeWaiters(t, f, 1)

	cancelLead()
	select {
	case err := <-lead:
		if err == nil {
			t.Fatal("the cancelled call must fail")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the cancelled call never returned")
	}
	close(gate)

	select {
	case got := <-waiter:
		if got.err != nil {
			t.Fatalf("a call with a live context failed because another call was cancelled: %v", got.err)
		}
		if got.rows != 1 {
			t.Fatalf("expected 1 row, got %d", got.rows)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the waiting call never returned")
	}
}
