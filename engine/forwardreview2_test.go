package engine_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/history"
	"github.com/ubgo/workflow/journal"
)

func (r *rig) failedOf(flow string) (ref workflow.RunRef) {
	r.t.Helper()
	r.eventually("a failed "+flow, func() bool {
		pg, _ := r.eng.Query(r.ctx, backend.RunQuery{Flow: flow, Statuses: []journal.RunStatus{journal.RunFailed}})
		for _, x := range pg.Runs {
			ref = workflow.RunRef{Flow: flow, ID: x.ID}
		}
		return ref.ID != ""
	})
	return ref
}

// One half of a refund failed; two levels up a hotel was given back too. The
// text says a refund can always be finished: it is held to its own call alone.
func TestForwardRefundBelowAnOrderWhoseTripWasCancelled(t *testing.T) {
	sig := workflow.NewSignal[in]("bank")
	var up, hotel atomic.Bool
	part := workflow.Define("fw-part", func(ctx workflow.Ctx, v in) (out, error) {
		if v.ID == "r2" {
			if _, err := workflow.Wait(ctx, "bank", sig); err != nil {
				return out{}, err
			}
		}
		return workflow.Do(ctx, "back", keyedFn{"back", func(context.Context, in) (out, error) {
			if !up.Load() {
				return out{}, errGone
			}
			return out{}, nil
		}}, v)
	}, workflow.Accepts(sig))
	refund := workflow.Define("fw-refund", func(ctx workflow.Ctx, v in) (out, error) {
		g, err := workflow.Spawn(ctx, "parts", part, []in{{"r1"}, {"r2"}})
		if err != nil {
			return out{}, err
		}
		_, err = workflow.Wait(ctx, "all", g.Done())
		return out{}, err
	})
	order := workflow.Define("fw-order", func(ctx workflow.Ctx, v in) (out, error) {
		if _, err := workflow.Do(ctx, "card", bankAct("card", func(string) {}), v); err != nil {
			return out{}, err
		}
		paid, _ := workflow.LastCall(ctx)
		_, _ = workflow.Call(workflow.Compensating(ctx, paid), "refund", refund, v, workflow.Timeout(200*time.Millisecond), workflow.Detach())
		return out{}, errC
	})
	trip := workflow.Define("fw-trip", func(ctx workflow.Ctx, v in) (out, error) {
		if _, err := workflow.Do(ctx, "hotel", bankAct("hotel", func(string) {}), v); err != nil {
			return out{}, err
		}
		h, _ := workflow.LastCall(ctx)
		_, err := workflow.Call(ctx, "order", order, v)
		if hotel.Load() {
			_, _ = workflow.Do(workflow.Compensating(ctx, h), "unhotel", bankAct("unhotel", func(string) {}), v)
		}
		return out{}, err
	})
	for _, h := range []bool{false, true} {
		hotel.Store(h)
		up.Store(false)
		r := newRig(t)
		r.worker(r.eng, defs(part, refund, order, trip))
		hd, _ := trip.Start(r.ctx, r.eng, in{ID: "t1"})
		_, _ = hd.Result(r.ctx)
		kid := r.failedOf("fw-part")
		up.Store(true)
		if err := r.eng.Reset(r.ctx, kid, journal.ResetRequest{From: "back#0"}); err != nil {
			t.Errorf("hotel given back %v: the refund cannot be finished: %v", h, err)
		}
	}
}

// A seat was swapped before the parcels were made, in the same tick of the
// clock. Its run knew of that, so a parcel can be reset alone.
func TestForwardGivenBackInTheSameTickBeforeTheCall(t *testing.T) {
	r := newFakeRig(t)
	testSwap(t, r, false)
}

// The same on a real clock, where the parcels were made by an attempt before
// too: the call that counts is the one the parcel runs for now.
func TestForwardGivenBackBetweenTwoAttemptsOfTheCall(t *testing.T) {
	testSwap(t, newRig(t), true)
}

func testSwap(t *testing.T, r *rig, twoAttempts bool) {
	sig := workflow.NewSignal[in]("depot")
	var full atomic.Bool
	full.Store(!twoAttempts)
	parcel := workflow.Define("fw-parcel", func(ctx workflow.Ctx, v in) (out, error) {
		if v.ID == "p2" {
			if _, err := workflow.Wait(ctx, "depot", sig); err != nil {
				return out{}, err
			}
		}
		return out{}, ro(ctx, "label", func() error { return errC })
	}, workflow.Accepts(sig))
	order := workflow.Define("fw-order", func(ctx workflow.Ctx, v in) (out, error) {
		if _, err := workflow.Do(ctx, "seatA", bankAct("seatA", func(string) {}), v); err != nil {
			return out{}, err
		}
		a, _ := workflow.LastCall(ctx)
		if err := ro(ctx, "stock", func() error {
			if full.Load() {
				return errC
			}
			return nil
		}); err != nil {
			if _, err := workflow.Do(workflow.Compensating(ctx, a), "release", bankAct("release", func(string) {}), v); err != nil {
				return out{}, err
			}
		}
		g, err := workflow.Spawn(ctx, "parcels", parcel, []in{{"p1"}, {"p2"}})
		if err != nil {
			return out{}, err
		}
		_, err = workflow.Wait(ctx, "all", g.Done())
		return out{}, err
	})
	r.worker(r.eng, defs(parcel, order))
	h, err := order.Start(r.ctx, r.eng, in{ID: "o1"})
	if err != nil {
		t.Fatal(err)
	}
	kid := r.failedOf("fw-parcel")
	if twoAttempts {
		full.Store(true)
		r.eventually("the order waits", func() bool { return r.status(h.Ref()) == workflow.StatusWaiting })
		if err := r.eng.Reset(r.ctx, h.Ref(), journal.ResetRequest{From: "stock#0"}); err != nil {
			t.Fatal(err)
		}
		r.eventually("the parcel fails again", func() bool {
			v, _ := history.Read(r.ctx, r.eng.Backend(), kid)
			return v.Attempt == 2 && v.Status == journal.RunFailed
		})
	}
	r.eventually("the order waits", func() bool { return r.status(h.Ref()) == workflow.StatusWaiting })
	if err := r.eng.Reset(r.ctx, kid, journal.ResetRequest{From: "label#0"}); err != nil {
		t.Errorf("the seat was given back before the parcels were made, and: %v", err)
	}
}
