package outboxtest

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/sqlstore/enginetest"
	"github.com/ubgo/workflow/sqlstore/outbox"
)

// TestAnOutboxDoesNotWaitForAConnectionForEver (SQLite): the app holds the only connection of
// the pool. Each call of the outbox ends with its ctx all the same, and Stop ends a relay
// that waits. On SQLite a statement is never cut short, and the wait for a connection
// was under the same ctx, without an end. Once the connection is free, all goes on.
func TestAnOutboxDoesNotWaitForAConnectionForEver(t *testing.T) {
	e := enginetest.SQLite()
	st := e.Open(t, e.Loc(t))
	db := st.DB()
	db.SetMaxOpenConns(1)
	all, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	ob, err := outbox.New(db, e.Dialect())
	if err != nil {
		t.Fatal(err)
	}
	if err := ob.Migrate(all); err != nil {
		t.Fatal(err)
	}
	relay := func() *outbox.Relay {
		t.Helper()
		rl, err := ob.NewRelay(down{}, []outbox.Route{outbox.Target(ship)})
		if err != nil {
			t.Fatal(err)
		}
		return rl
	}
	held, err := db.Conn(all)
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close() // before the store closes, or a call that still waits would keep it

	const most = 15 * time.Second
	for name, call := range map[string]func(context.Context) error{
		"Requeue":  func(ctx context.Context) error { return ob.Requeue(ctx, "none") },
		"ListDead": func(ctx context.Context) error { _, err := ob.ListDead(ctx, outbox.DeadQuery{}); return err },
		"ListDead, a page on": func(ctx context.Context) error {
			_, err := ob.ListDead(ctx, outbox.DeadQuery{After: "none"})
			return err
		},
		"Flush": func(ctx context.Context) error { _, err := relay().Flush(ctx); return err },
	} {
		ctx, cancel := context.WithTimeout(all, 50*time.Millisecond)
		done := make(chan error, 1)
		go func() { done <- call(ctx) }()
		select {
		case err := <-done:
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("%s with no connection free: %v, want the end of its ctx", name, err)
			}
		case <-time.After(most):
			t.Errorf("%s still waits for a connection %v after its ctx ended", name, most)
		}
		cancel()
	}

	rl := relay()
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
	case <-time.After(most):
		t.Errorf("Stop still waits %v after the relay was to end", most)
	}

	if err := held.Close(); err != nil {
		t.Fatal(err)
	}
	if err := ob.Requeue(all, "none"); !errors.Is(err, workflow.ErrNotFound) {
		t.Errorf("Requeue with the connection free again: %v, want ErrNotFound", err)
	}
}
