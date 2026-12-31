package engine_test

import (
	"context"
	"errors"
	"strings"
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

func bankAct(name string, fn func(string)) keyedFn {
	return keyedFn{name, func(ctx context.Context, _ in) (out, error) { k, _ := workflow.CallKey(ctx); fn(k); return out{}, nil }}
}

func (r *rig) only(flow string) workflow.RunRef {
	r.t.Helper()
	pg, err := r.eng.Query(r.ctx, backend.RunQuery{Flow: flow})
	if err != nil || len(pg.Runs) != 1 {
		r.t.Fatal(flow, err, len(pg.Runs))
	}
	return workflow.RunRef{Flow: flow, ID: pg.Runs[0].ID}
}

// The order charges its card, spawns two parcels and fails, so it refunds the
// card. One parcel had failed; reset alone, it ships.
func TestForwardParcelResetAloneAfterTheRefund(t *testing.T) {
	r := newRig(t)
	b := newBank()
	var up atomic.Bool
	var shipped atomic.Int32
	sig := workflow.NewSignal[in]("depot")
	parcel := workflow.Define("f4-parcel", func(ctx workflow.Ctx, v in) (out, error) {
		if v.ID == "p2" {
			if _, err := workflow.Wait(ctx, "depot", sig); err != nil {
				return out{}, err
			}
		}
		if err := ro(ctx, "label", func() error {
			if !up.Load() {
				return errC
			}
			return nil
		}); err != nil {
			return out{}, err
		}
		return workflow.Do(ctx, "send", bankAct("send", func(string) { shipped.Add(1) }), v)
	}, workflow.Accepts(sig))
	failed := make(chan struct{})
	order := workflow.Define("f4-order", func(ctx workflow.Ctx, v in) (out, error) {
		if _, err := workflow.Do(ctx, "card", bankAct("card", b.charge), v); err != nil {
			return out{}, err
		}
		paid, _ := workflow.LastCall(ctx)
		if _, err := workflow.Spawn(ctx, "parcels", parcel, []in{{"p1"}, {"p2"}}); err != nil {
			return out{}, err
		}
		if err := ro(ctx, "invoice", func() error { hold(t, failed); return errC }); err != nil {
			_, _ = workflow.Do(workflow.Compensating(ctx, paid), "refund", bankAct("refund", b.void), v)
			return out{}, err
		}
		return out{}, nil
	})
	r.worker(r.eng, defs(parcel, order))
	h, _ := order.Start(r.ctx, r.eng, in{ID: "o1"}, workflow.Key("o1"))
	var kid workflow.RunRef
	r.eventually("a parcel fails", func() bool {
		pg, err := r.eng.Query(r.ctx, backend.RunQuery{Flow: "f4-parcel"})
		for _, x := range pg.Runs {
			if err == nil && x.Status == journal.RunFailed {
				kid = workflow.RunRef{Flow: "f4-parcel", ID: x.ID}
			}
		}
		return kid.ID != ""
	})
	close(failed)
	_, err := h.Result(r.ctx)
	t.Log("the order:", err, b.text())
	up.Store(true)
	if err := r.eng.Reset(r.ctx, kid, journal.ResetRequest{From: "label#0"}); err != nil {
		return // the card was given back after the parcels were made
	}
	r.eventually("the parcel ends", func() bool { return r.status(kid) == workflow.StatusDone })
	if shipped.Load() == 1 && b.standing() == 0 {
		t.Errorf("shipped after the card was given back, with no refusal\n%s", b.text())
	}
}

// A payment whose own refund got no answer failed, and its order took that.
// The refusal of a reset of the payment alone names a way that is refused.
func TestForwardWayOnOfAChildWhoseEndWasTaken(t *testing.T) {
	r := newRig(t)
	b := newBank()
	pay := workflow.Define("f5-pay", func(ctx workflow.Ctx, v in) (out, error) {
		if _, err := workflow.Do(ctx, "card", bankAct("card", b.charge), v); err != nil {
			return out{}, err
		}
		paid, _ := workflow.LastCall(ctx)
		if err := ro(ctx, "label", func() error { return errC }); err != nil {
			_, _ = workflow.Do(workflow.Compensating(ctx, paid), "refund", keyedFn{"refund", func(context.Context, in) (out, error) { return out{}, errGone }}, v)
			return out{}, err
		}
		return out{}, nil
	})
	order := workflow.Define("f5-order", func(ctx workflow.Ctx, v in) (out, error) { return workflow.Call(ctx, "pay", pay, v) })
	r.worker(r.eng, defs(pay, order))
	h, _ := order.Start(r.ctx, r.eng, in{ID: "o1"})
	_, _ = h.Result(r.ctx)
	kid := r.only("f5-pay")
	err := r.eng.Reset(r.ctx, kid, journal.ResetRequest{From: "label#0"})
	var no *journal.ForwardError
	if !errors.As(err, &no) {
		t.Fatal(err)
	}
	for _, w := range no.Ways {
		if from, ok := strings.CutPrefix(w, "reset from "); ok {
			from, _, _ = strings.Cut(from, ",")
			from, keep := strings.CutSuffix(from, " with KeepDone")
			if err := r.eng.Reset(r.ctx, kid, journal.ResetRequest{From: from, KeepDone: keep}); err != nil {
				t.Errorf("%q, and following it: %v", w, err)
				t.Logf("and the order from pay#0: %v", r.eng.Reset(r.ctx, h.Ref(), journal.ResetRequest{From: "pay#0"}))
			}
		}
	}
}

// The order gave a seat back and waits for an approval. Its refusal says to
// start a new run and never that this one still runs, which then ships beside it.
func TestForwardNewRunBesideOneThatStillWaits(t *testing.T) {
	r := newRig(t)
	sig := workflow.NewSignal[in]("approve")
	var shipped atomic.Int32
	order := workflow.Define("f9-order", func(ctx workflow.Ctx, v in) (out, error) {
		if _, err := workflow.Do(ctx, "seatA", bankAct("seatA", func(string) {}), v); err != nil {
			return out{}, err
		}
		a, _ := workflow.LastCall(ctx)
		if _, err := workflow.Do(workflow.Compensating(ctx, a), "release", bankAct("release", func(string) {}), v); err != nil {
			return out{}, err
		}
		if _, err := workflow.Wait(ctx, "approval", sig); err != nil {
			return out{}, err
		}
		return workflow.Do(ctx, "parcel", bankAct("parcel", func(string) { shipped.Add(1) }), v)
	}, workflow.Accepts(sig))
	r.worker(r.eng, defs(order))
	first, _ := order.Start(r.ctx, r.eng, in{ID: "o1"})
	r.eventually("it waits", func() bool { return r.status(first.Ref()) == workflow.StatusWaiting })
	err := r.eng.Reset(r.ctx, first.Ref(), journal.ResetRequest{From: "seatA#0"})
	if !errors.As(err, new(*journal.ForwardError)) {
		t.Fatal(err)
	}
	second, serr := order.Start(r.ctx, r.eng, in{ID: "o1"})
	if serr != nil {
		t.Fatal(serr)
	}
	for _, h := range []workflow.RunRef{first.Ref(), second.Ref()} {
		r.eventually("it waits", func() bool { return r.status(h) == workflow.StatusWaiting })
		if err := workflow.Send(r.ctx, r.eng, h, sig, in{}); err != nil {
			t.Fatal(err)
		}
		r.eventually("it ends", func() bool { return r.status(h).Ended() })
	}
	if shipped.Load() == 2 && !strings.Contains(err.Error(), "cancel") {
		t.Errorf("two parcels; the refusal does not say that the run still waits, or to cancel it: %v", err)
	}
}

// A payment that timed out was voided and still waits: asked about alone,
// its refusal leaves it out of what still runs, and it charges beside the new run.
func TestForwardAskedRunThatStillWaitsIsListed(t *testing.T) {
	r := newRig(t)
	b := newBank()
	sig := workflow.NewSignal[in]("card-present")
	pay := workflow.Define("f9b-pay", func(ctx workflow.Ctx, v in) (out, error) {
		if _, err := workflow.Wait(ctx, "present", sig); err != nil {
			return out{}, err
		}
		return workflow.Do(ctx, "card", bankAct("card", b.charge), v)
	}, workflow.Accepts(sig))
	order := workflow.Define("f9b-order", func(ctx workflow.Ctx, v in) (out, error) {
		_, err := workflow.Call(ctx, "pay", pay, v, workflow.Timeout(50*time.Millisecond), workflow.Detach())
		paid, _ := workflow.LastCall(ctx)
		if err != nil {
			_, _ = workflow.Do(workflow.Compensating(ctx, paid), "void", bankAct("void", b.void), v)
		}
		return out{}, err
	})
	r.worker(r.eng, defs(pay, order))
	h, _ := order.Start(r.ctx, r.eng, in{ID: "o1"})
	_, _ = h.Result(r.ctx)
	kid := r.only("f9b-pay")
	err := r.eng.Reset(r.ctx, kid, journal.ResetRequest{From: "present#0"})
	var no *journal.ForwardError
	if !errors.As(err, &no) {
		t.Fatal(err)
	}
	t.Log(r.status(kid), err)
	for _, e := range no.Effects {
		if e.Run == kid.ID && e.State == journal.EffectRuns {
			return
		}
	}
	if s := workflow.Send(r.ctx, r.eng, kid, sig, in{}); s != nil {
		t.Fatal(s)
	}
	r.eventually("it charges", func() bool { return b.standing() == 1 })
	t.Errorf("pay#0 still waits and may charge (it just did), and the list does not have it: %v", no.Effects)
}
