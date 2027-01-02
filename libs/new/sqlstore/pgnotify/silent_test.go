package pgnotify

import (
	"context"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
)

// lossy is a connection that can break and say nothing: what is sent on it is lost, and
// nothing comes back.
type lossy struct {
	net.Conn
	lost *atomic.Bool
	sent chan struct{} // one for each write that went out, while there is room
}

func (c lossy) Write(b []byte) (int, error) {
	if c.lost.Load() {
		return len(b), nil
	}
	select {
	case c.sent <- struct{}{}:
	default:
	}
	return c.Conn.Write(b)
}

// TestAConnectionThatWentSilentIsGivenUp: Listen returns, so that its caller listens
// again. A connection that is only quiet stays, and still brings each notification.
func TestAConnectionThatWentSilentIsGivenUp(t *testing.T) {
	plain := pool(t)
	cfg, err := pgx.ParseConfig(os.Getenv("WFTEST_PG_DSN"))
	if err != nil {
		t.Fatal("parse the test DSN") // never print it
	}
	var lost atomic.Bool
	sent := make(chan struct{}, 100)
	dial := cfg.DialFunc
	cfg.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
		c, err := dial(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		return lossy{c, &lost, sent}, nil
	}
	db := stdlib.OpenDB(*cfg)
	defer db.Close()
	n := &Notifier{db: db, quiet: 100 * time.Millisecond, answer: 10 * time.Second}
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()
	wakes := make(chan struct{}, 16)
	done := make(chan error, 1)
	go func() { done <- n.Listen(ctx, "pgnotify_silent", func() { wakes <- struct{}{} }) }()
	wait := func(what string) {
		t.Helper()
		select {
		case <-wakes:
		case err := <-done:
			t.Fatalf("%s: Listen returned %v", what, err)
		case <-ctx.Done():
			t.Fatalf("%s: no wake", what)
		}
	}
	wait("at the beginning")
	for range 3 {
		for len(sent) > 0 { // those of before
			<-sent
		}
		for range 3 { // it was quiet, and Listen asked three times whether it is there
			select {
			case <-sent:
			case <-ctx.Done():
				t.Fatal("Listen did not ask a quiet connection")
			}
		}
		if err := New(plain).Notify(ctx, "pgnotify_silent"); err != nil {
			t.Fatal(err)
		}
		wait("after a quiet time")
	}
	lost.Store(true)
	if err := <-done; err == nil || ctx.Err() != nil {
		t.Errorf("Listen on a connection that went silent: %v after %v; want an error before its ctx ends", err, ctx.Err())
	}
}
