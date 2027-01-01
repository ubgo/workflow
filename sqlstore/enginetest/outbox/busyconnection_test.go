package outboxtest

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/sqlstore/enginetest"
	"github.com/ubgo/workflow/sqlstore/outbox"
)

// stillWaits is how long after its end a call may take before a test says that it waits for ever.
const stillWaits = 15 * time.Second

// oneConnection is an outbox on SQLite whose app holds the only connection of the pool, until
// release or the end of the test.
func oneConnection(t *testing.T) (ctx context.Context, db *sql.DB, ob *outbox.Outbox, release func()) {
	t.Helper()
	e := enginetest.SQLite()
	db = e.Open(t, e.Loc(t)).DB()
	db.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	ob, err := outbox.New(db, e.Dialect())
	if err != nil {
		t.Fatal(err)
	}
	if err := ob.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	held, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	release = func() { _ = held.Close() } // again does nothing
	t.Cleanup(release)                    // before the store closes, or a call that still waits would keep it
	return ctx, db, ob, release
}

func relayOf(t *testing.T, ob *outbox.Outbox) *outbox.Relay {
	t.Helper()
	rl, err := ob.NewRelay(down{}, []outbox.Route{outbox.Target(ship)})
	if err != nil {
		t.Fatal(err)
	}
	return rl
}

// TestAnOutboxDoesNotWaitForAConnectionForEver (SQLite): the app holds the only connection of
// the pool. Each call of the outbox ends with its ctx all the same. On SQLite a
// statement is never cut short, and the wait for a connection was under the same ctx, without
// an end. Once the connection is free, all goes on.
func TestAnOutboxDoesNotWaitForAConnectionForEver(t *testing.T) {
	all, _, ob, release := oneConnection(t)
	for name, call := range map[string]func(context.Context) error{
		"Requeue":  func(ctx context.Context) error { return ob.Requeue(ctx, "none") },
		"ListDead": func(ctx context.Context) error { _, err := ob.ListDead(ctx, outbox.DeadQuery{}); return err },
		"ListDead, a page on": func(ctx context.Context) error {
			_, err := ob.ListDead(ctx, outbox.DeadQuery{After: "none"})
			return err
		},
		"Flush": func(ctx context.Context) error { _, err := relayOf(t, ob).Flush(ctx); return err },
	} {
		ctx, cancel := context.WithTimeout(all, 50*time.Millisecond)
		done := make(chan error, 1)
		go func() { done <- call(ctx) }()
		select {
		case err := <-done:
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("%s with no connection free: %v, want the end of its ctx", name, err)
			}
		case <-time.After(stillWaits):
			t.Errorf("%s still waits for a connection %v after its ctx ended", name, stillWaits)
		}
		cancel()
	}

	release()
	if err := ob.Requeue(all, "none"); !errors.Is(err, workflow.ErrNotFound) {
		t.Errorf("Requeue with the connection free again: %v, want ErrNotFound", err)
	}
}

// Stop ends a relay that waits for a connection, as the calls end with their ctx.
func TestARelayStopsWhileItWaitsForAConnection(t *testing.T) {
	all, db, ob, _ := oneConnection(t)
	rl := relayOf(t, ob)
	before := db.Stats().WaitCount
	if err := rl.Start(all); err != nil {
		t.Fatal(err)
	}
	for tick := time.NewTicker(time.Millisecond); db.Stats().WaitCount == before; {
		select {
		case <-tick.C:
		case <-all.Done():
			t.Fatal("setting: the relay never asked for a connection")
		}
	}
	stopped := make(chan struct{})
	go func() { rl.Stop(); close(stopped) }()
	select {
	case <-stopped:
	case <-time.After(stillWaits):
		t.Errorf("Stop still waits %v after the relay was to end", stillWaits)
	}
}
