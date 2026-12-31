package outboxtest

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/sqlstore/enginetest"
	"github.com/ubgo/workflow/sqlstore/outbox"
)

// noted is a host that notes the flows it is asked to start, in order, and does
// something before each start of one of them.
type noted struct {
	workflow.Host
	flow   string
	before func(ctx context.Context)
	flows  []string
}

func (h *noted) Start(ctx context.Context, req workflow.StartRequest) (workflow.RunRef, error) {
	h.flows = append(h.flows, req.Flow)
	if req.Flow == h.flow {
		h.before(ctx)
	}
	return h.Host.Start(ctx, req)
}

// clockedOutbox is the outbox of r on a clock a minute ahead, so that what the clock of
// the database has as written now is due.
func clockedOutbox(t *testing.T, r *rig) (*outbox.Outbox, *clock.Fake) {
	t.Helper()
	clk := clock.NewFake(time.Now().Add(time.Minute))
	opts := []outbox.Option{outbox.WithClock(clk)}
	if r.e.Name == "postgres" {
		opts = append(opts, outbox.WithTablePrefix(r.loc))
	}
	ob, err := outbox.New(r.st.DB(), r.e.Dialect(), opts...)
	if err != nil {
		t.Fatal(err)
	}
	return ob, clk
}

// TestASlowFlowKeepsNoOtherFlowWaiting: twenty older entries of a flow, each of whose
// starts takes ten seconds, wait beside one entry of another flow. A lease has time for
// five of them. The other flow is first in every second claim, so its entry is started
// after one lease at the latest, and not after the whole backlog.
func TestASlowFlowKeepsNoOtherFlowWaiting(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		const slow, aLease = 20, 5
		for name, slowFirst := range map[string]bool{"the slow flow has the turn": true, "the other has it": false} {
			t.Run(name, func(t *testing.T) {
				r := newRig(t, e)
				for i := range slow {
					r.write(t, true, ship, order{Test: t.Name(), ID: fmt.Sprint("slow-", i)})
				}
				r.write(t, true, other, order{Test: t.Name(), ID: "other"})
				ob, clk := clockedOutbox(t, r)
				host := &noted{Host: r.eng, flow: ship.Name(), before: func(context.Context) { clk.Advance(10 * time.Second) }}
				routes, want := []outbox.Route{outbox.Target(ship), outbox.Target(other)}, 0
				if slowFirst { // the first claim begins with the second route
					slices.Reverse(routes)
					want = aLease
				}
				relay, err := ob.NewRelay(host, routes, outbox.WithBatchSize(10))
				if err != nil {
					t.Fatal(err)
				}
				if n, err := relay.Flush(r.ctx); err != nil || n != slow+1 {
					t.Fatalf("setting: the flush did %d entries, %v; want all %d", n, err, slow+1)
				}
				if before := slices.Index(host.flows, other.Name()); before != want {
					t.Errorf("the other flow was started after %d of the slow ones, want %d", before, want)
				}
			})
		}
	})
}

// TestAFlowOutOfTimeGoesBehind: the start of the first entry uses up its time. The next
// one is of the other flow, though the first flow has the turn and older entries.
func TestAFlowOutOfTimeGoesBehind(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newRig(t, e)
		for i := range 3 {
			r.write(t, true, ship, order{Test: t.Name(), ID: fmt.Sprint("late-", i)})
		}
		r.write(t, true, other, order{Test: t.Name(), ID: "other"})
		host := &noted{Host: r.eng, flow: ship.Name(), before: func(ctx context.Context) { <-ctx.Done() }}
		relay, err := r.ob.NewRelay(host, []outbox.Route{outbox.Target(other), outbox.Target(ship)}, // the first claim begins with the second
			outbox.WithStartTimeout(100*time.Millisecond), outbox.WithBackoff(time.Hour, time.Hour))
		if err != nil {
			t.Fatal(err)
		}
		if n, err := relay.Flush(r.ctx); err != nil || n != 1 {
			t.Fatalf("the flush did %d entries, %v; want the one of the other flow", n, err)
		}
		if want := []string{ship.Name(), other.Name(), ship.Name(), ship.Name()}; !slices.Equal(host.flows, want) {
			t.Errorf("started %v, want %v", host.flows, want)
		}
	})
}

// TestAFlushGoesOnAfterALease: seven starts of ten seconds are due, and a lease has time
// for five. One flush does them all, though they are fewer than a batch.
func TestAFlushGoesOnAfterALease(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newRig(t, e)
		for i := range 7 {
			r.write(t, true, ship, order{Test: t.Name(), ID: fmt.Sprint("slow-", i)})
		}
		ob, clk := clockedOutbox(t, r)
		host := &noted{Host: r.eng, flow: ship.Name(), before: func(context.Context) { clk.Advance(10 * time.Second) }}
		relay, err := ob.NewRelay(host, []outbox.Route{outbox.Target(ship)})
		if err != nil {
			t.Fatal(err)
		}
		if n, err := relay.Flush(r.ctx); err != nil || n != 7 {
			t.Errorf("the flush did %d entries, %v; want all 7", n, err)
		}
	})
}

// TestAFailingFlowEndsNoFlush: a whole batch of the flow that has the turn fails. The
// other flow has its turn in the same flush, also when its relay is new each time.
func TestAFailingFlowEndsNoFlush(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newRig(t, e)
		for i := range 3 {
			r.write(t, true, ship, order{Test: t.Name(), ID: fmt.Sprint("fails-", i)})
		}
		r.write(t, true, other, order{Test: t.Name(), ID: "other"})
		relay, err := r.ob.NewRelay(&downFor{Host: r.eng, flow: ship.Name()}, []outbox.Route{outbox.Target(other), outbox.Target(ship)},
			outbox.WithBatchSize(1), outbox.WithBackoff(0, 0)) // so the failed ones are due again at once
		if err != nil {
			t.Fatal(err)
		}
		if n, err := relay.Flush(r.ctx); err != nil || n != 1 {
			t.Errorf("the flush did %d entries, %v; want the one of the other flow", n, err)
		}
	})
}

// downFor is a host whose starts of one flow fail.
type downFor struct {
	workflow.Host
	flow string
}

func (h *downFor) Start(ctx context.Context, req workflow.StartRequest) (workflow.RunRef, error) {
	if req.Flow == h.flow {
		return workflow.RunRef{}, errors.New("the service is down")
	}
	return h.Host.Start(ctx, req)
}
