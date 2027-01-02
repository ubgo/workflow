package enginetest_test

import (
	"bytes"
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/enginetest"
	"github.com/ubgo/workflow/sqlstore/outbox"
)

// leavesDeadline is a connection on which a call, cancelled just as it ends, leaves its
// deadline to the next one. It plays what a busy machine does now and then: the
// statement with mark takes so long to send that pgx reads the answer in the
// background, and goes on reading; then its ctx ends.
type leavesDeadline struct {
	net.Conn
	mark   []byte
	cancel func()
	over   <-chan struct{} // the test's own end: pgx did not read ahead

	mu     sync.Mutex
	armed  bool
	reads  int           // begun since the statement was sent
	second chan struct{} // closed as the second of them begins
	failed chan struct{} // closed when that one has failed
}

func (c *leavesDeadline) Write(p []byte) (int, error) {
	if !bytes.Contains(p, c.mark) {
		return c.Conn.Write(p)
	}
	c.mu.Lock()
	c.armed = true
	c.mu.Unlock()
	n, err := c.Conn.Write(p)
	if err != nil {
		return n, err
	}
	select {
	case <-c.second: // the whole answer is read, and the background reader waits for more
	case <-c.over:
		return n, context.DeadlineExceeded
	}
	c.cancel()
	select {
	case <-c.failed:
	case <-c.over:
	}
	return n, nil
}

func (c *leavesDeadline) Read(p []byte) (int, error) {
	c.mu.Lock()
	nth := 0
	if c.armed {
		c.reads++
		nth = c.reads
	}
	c.mu.Unlock()
	if nth == 2 {
		close(c.second)
		defer close(c.failed)
	}
	return c.Conn.Read(p)
}

// TestACancelledCallLeavesNoDeadline: a call is cancelled just as it ends, and pgx gives
// the deadline of it to the next one on that connection. The store's next call, which
// has no deadline, goes through on another connection, as a write and as a read. Each read
// here is the first of its statement: one that the connection has prepared already passes over
// what was left.
func TestACancelledCallLeavesNoDeadline(t *testing.T) {
	dsn := enginetest.PostgresDSN(t)
	for name, call := range map[string]func(r rig, ob *outbox.Outbox) error{
		"a write": func(r rig, _ *outbox.Outbox) error {
			_, err := r.be.Create(r.ctx, queuedRun("after", "sha256"))
			return err
		},
		"a read": func(r rig, _ *outbox.Outbox) error {
			_, err := r.be.Get(r.ctx, workflow.RunRef{ID: "first"})
			return err
		},
		"a snapshot": func(r rig, _ *outbox.Outbox) error {
			_, err := r.be.Snapshot(r.ctx, journal.RunID("first"))
			return err
		},
		"a read of the outbox": func(r rig, ob *outbox.Outbox) error {
			_, err := ob.ListDead(r.ctx, outbox.DeadQuery{})
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			whole := limited(t, time.Minute)
			cfg, err := pgx.ParseConfig(dsn)
			if err != nil {
				t.Fatal("the Postgres address does not parse") // never the error: it may quote the address
			}
			cut, cancel := context.WithCancel(t.Context())
			defer cancel()
			cfg.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
				c, err := (&net.Dialer{}).DialContext(ctx, network, addr)
				if err != nil {
					return nil, err
				}
				return &leavesDeadline{
					Conn: c, mark: []byte("SELECT 41"), cancel: cancel, over: whole.Done(), second: make(chan struct{}), failed: make(chan struct{}),
				}, nil
			}
			through := stdlib.RegisterConnConfig(cfg)
			t.Cleanup(func() { stdlib.UnregisterConnConfig(through) })
			r := newRig(t, whole, enginetest.Postgres(through), nil)
			first := queuedRun("first", "sha256")
			first.ID = "first"
			if _, err := r.be.Create(r.ctx, first); err != nil {
				t.Fatal(err)
			}
			ob, err := outbox.New(r.s.DB(), r.e.Dialect(), outbox.WithTablePrefix(r.loc))
			if err != nil {
				t.Fatal(err)
			}
			if err := ob.Migrate(r.ctx); err != nil {
				t.Fatal(err)
			}
			r.s.DB().SetMaxOpenConns(1)  // the next call has the connection of the last one
			server := func() (pid int) { // of the connection
				t.Helper()
				if err := r.s.DB().QueryRowContext(r.ctx, "SELECT pg_backend_pid()").Scan(&pid); err != nil {
					t.Fatal(err)
				}
				return pid
			}
			before := server()
			_, err = r.s.DB().ExecContext(cut, "SELECT 41")
			if cut.Err() == nil {
				t.Fatalf("the call was not cancelled as it ended: %v", err)
			}
			t.Logf("the cancelled call: %v", err)
			if err := call(r, ob); err != nil {
				t.Errorf("%s with no deadline, after a cancelled call: %v", name, err)
			}
			if server() == before {
				t.Errorf("%s had the connection of the cancelled call: no deadline was left on it", name)
			}
		})
	}
}
