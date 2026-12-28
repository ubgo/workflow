package outboxtest

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/sqlstore/enginetest"
	"github.com/ubgo/workflow/sqlstore/outbox"
)

// held keeps each test's limited run in its call until the test closes the
// channel, so the run holds its slot.
var held sync.Map

func holdFor(test string) chan struct{} {
	v, _ := held.LoadOrStore(test, make(chan struct{}))
	return v.(chan struct{})
}

// limited allows one run per test at a time and skips a start when full.
var limited = workflow.Define("outbox-limited", func(ctx workflow.Ctx, in order) (string, error) {
	return workflow.Run(ctx, "hold", func(c context.Context) (string, error) {
		v, _ := runs.LoadOrStore(in.Test+"/"+in.ID, new(atomic.Int64))
		v.(*atomic.Int64).Add(1)
		select {
		case <-holdFor(in.Test):
		case <-c.Done():
			return "", c.Err()
		}
		return in.ID, nil
	})
}).LimitBy(1, func(in order) string { return "outbox-limited:" + in.Test }, workflow.SkipWhenFull())

// TestRelaySkipped: a start the flow's SkipWhenFull limit refuses is done,
// not a failure: the entry is removed, nothing is retried, and the skipped
// run never starts, also after the slot is free again.
func TestRelaySkipped(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		r := newRig(t, e)
		test := t.Name()
		first := r.write(t, true, limited, order{Test: test, ID: "a"})
		r.write(t, true, limited, order{Test: test, ID: "b"})
		relay, err := r.ob.NewRelay(r.eng, []outbox.Route{outbox.Target(limited)}, outbox.WithBackoff(0, 0))
		if err != nil {
			t.Fatal(err)
		}
		if n, err := relay.Flush(r.ctx); err != nil || n != 2 {
			t.Fatalf("flush: %d, %v; want 2 (one started, one skipped)", n, err)
		}
		if p := r.pending(t); p != 0 {
			t.Fatalf("%d entries left after a skip; want 0", p)
		}
		if _, err := waitRan(r.ctx, test+"/a"); err != nil {
			t.Fatal(err)
		}
		close(holdFor(test))
		if n, err := relay.Flush(r.ctx); err != nil || n != 0 {
			t.Fatalf("flush after the slot is free: %d, %v; want 0", n, err)
		}
		if _, err := limited.Attach(r.eng, limited.Key(first)).Result(r.ctx); err != nil {
			t.Fatal(err)
		}
		if n := ran(test + "/b"); n != 0 {
			t.Fatalf("the skipped start ran %d times", n)
		}
	})
}
