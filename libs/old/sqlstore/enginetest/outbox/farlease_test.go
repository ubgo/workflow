package outboxtest

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/sqlstore/enginetest"
	"github.com/ubgo/workflow/sqlstore/outbox"
)

// duringStart is a host that does something before each start.
type duringStart struct {
	workflow.Host
	do func()
}

func (h *duringStart) Start(ctx context.Context, req workflow.StartRequest) (workflow.RunRef, error) {
	h.do()
	return h.Host.Start(ctx, req)
}

// TestALeaseOfCenturiesHolds: a lease that ends after the last time a column holds keeps
// its entries from another relay. It ended before it began.
func TestALeaseOfCenturiesHolds(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newRig(t, e)
		r.write(t, true, ship, order{Test: t.Name(), ID: "x"})
		second, err := r.ob.NewRelay(r.eng, []outbox.Route{outbox.Target(ship)})
		if err != nil {
			t.Fatal(err)
		}
		took := -1
		first, err := r.ob.NewRelay(&duringStart{r.eng, func() {
			if took, err = second.Flush(r.ctx); err != nil {
				t.Error(err)
			}
		}}, []outbox.Route{outbox.Target(ship)}, outbox.WithLease(math.MaxInt64))
		if err != nil {
			t.Fatal(err)
		}
		if n, err := first.Flush(r.ctx); err != nil || n != 1 || took != 0 {
			t.Errorf("the relay with the lease delivered %d, %v, and the other took %d of its entries; want 1 and 0", n, err, took)
		}
	})
}

// TestAWaitOfCenturiesIsNotOver: a failed entry whose backoff ends after the last time a
// column holds waits until then, by the clock of the database and by one of WithClock.
func TestAWaitOfCenturiesIsNotOver(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newRig(t, e)
		opts := []outbox.Option{outbox.WithClock(clock.NewFake(time.Now().Add(time.Minute)))}
		if e.Name == "postgres" {
			opts = append(opts, outbox.WithTablePrefix(r.loc))
		}
		// a minute ahead, so that what the database's clock has as written now is due
		clocked, err := outbox.New(r.st.DB(), e.Dialect(), opts...)
		if err != nil {
			t.Fatal(err)
		}
		for name, ob := range map[string]*outbox.Outbox{"the database's clock": r.ob, "a clock": clocked} {
			id := r.write(t, true, ship, order{Test: t.Name(), ID: name})
			starts := 0
			relay, err := ob.NewRelay(&duringStart{failing{}, func() { starts++ }}, []outbox.Route{outbox.Target(ship)},
				outbox.WithBackoff(math.MaxInt64, math.MaxInt64))
			if err != nil {
				t.Fatal(err)
			}
			for range 2 {
				if n, err := relay.Flush(r.ctx); err != nil || n != 0 {
					t.Fatalf("%s: %d entries were delivered, %v; want none", name, n, err)
				}
			}
			if starts != 1 {
				t.Errorf("%s: %d starts, want one: the entry waits", name, starts)
			}
			var due int64
			if err := r.st.DB().QueryRowContext(r.ctx, r.q("SELECT due FROM "+r.table()+" WHERE id = ?"), id).Scan(&due); err != nil {
				t.Fatal(err)
			}
			if due != math.MaxInt64-1 {
				t.Errorf("%s: due at %d, want the last time that a column holds", name, due)
			}
		}
	})
}

// failing is a host that starts nothing.
type failing struct{ workflow.Host }

func (failing) Start(context.Context, workflow.StartRequest) (workflow.RunRef, error) {
	return workflow.RunRef{}, errors.New("the host is away")
}

// TestAStartTimeoutOfCenturiesIsNoShortOne: twice the start timeout is more than a
// Duration holds, and the rule on the lease still sees that it is longer.
func TestAStartTimeoutOfCenturiesIsNoShortOne(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newRig(t, e)
		_, err := r.ob.NewRelay(r.eng, []outbox.Route{outbox.Target(ship)}, outbox.WithStartTimeout(math.MaxInt64/2+1), outbox.WithLease(math.MaxInt64))
		if !errors.Is(err, outbox.ErrInvalid) {
			t.Errorf("a lease shorter than twice the start timeout: %v, want ErrInvalid", err)
		}
	})
}
