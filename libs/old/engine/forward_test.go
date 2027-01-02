package engine_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/history"
	"github.com/ubgo/workflow/journal"
)

// bank dedupes charges and refunds by key. A void gives back what the order
// paid up to now.
type bank struct {
	mu      sync.Mutex
	charges map[string]bool // key: still stands
	voids   map[string]bool
	log     []string
}

func newBank() *bank                 { return &bank{charges: map[string]bool{}, voids: map[string]bool{}} }
func (b *bank) l(s string, a ...any) { b.log = append(b.log, fmt.Sprintf(s, a...)) }
func (b *bank) charge(k string) {
	defer changed() // after the unlock
	b.mu.Lock()
	defer b.mu.Unlock()
	if stands, ok := b.charges[k]; ok {
		b.l("charge %s: stored answer (stands %v)", k, stands)
		return
	}
	b.charges[k] = true
	b.l("charge %s: made", k)
}
func (b *bank) void(k string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.voids[k] {
		b.l("void %s: stored answer", k)
		return
	}
	b.voids[k] = true
	n := 0
	for c, s := range b.charges {
		if s {
			b.charges[c] = false
			n++
		}
	}
	b.l("void %s: gave back %d", k, n)
}
func (b *bank) standing() (n int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, s := range b.charges {
		if s {
			n++
		}
	}
	return n
}
func (b *bank) text() string { b.mu.Lock(); defer b.mu.Unlock(); return strings.Join(b.log, "\n") }

// A void is sent and its reply is lost, and the payment that had timed out charges
// after it. The operator sends the void again under its own key, and the bank gives
// its stored answer. The payment is not made again, before that or after it.
func TestForwardVoidAskedAgainAfterALateCharge(t *testing.T) {
	r := newRig(t)
	b := newBank()
	release := make(chan struct{})
	var voids atomic.Int32
	var first atomic.Bool
	pay := workflow.Define("ra-pay", func(ctx workflow.Ctx, v in) (out, error) {
		return workflow.Do(ctx, "card", keyedFn{"card", func(ctx context.Context, v in) (out, error) {
			k, _ := workflow.CallKey(ctx)
			if first.CompareAndSwap(false, true) {
				hold(t, release)
			}
			b.charge(k)
			return out{}, nil
		}}, v)
	})
	order := workflow.Define("ra-order", func(ctx workflow.Ctx, v in) (out, error) {
		_, err := workflow.Call(ctx, "pay", pay, v, workflow.Timeout(100*time.Millisecond))
		paid, _ := workflow.LastCall(ctx)
		if err == nil {
			err = ro(ctx, "courier", func() error {
				return errC
			})
		}
		if err != nil {
			_, _ = workflow.Do(workflow.Compensating(ctx, paid), "void", keyedFn{"void", func(ctx context.Context, v in) (out, error) {
				k, _ := workflow.CallKey(ctx)
				b.void(k)
				if voids.Add(1) == 1 {
					return out{}, errors.New("reply lost")
				}
				return out{}, nil
			}}, v, workflow.Retry(workflow.RetryPolicy{Attempts: 1}))
			return out{}, err
		}
		return out{}, nil
	})
	r.worker(r.eng, defs(pay, order))
	h, err := order.Start(r.ctx, r.eng, in{ID: "o1"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = h.Result(r.ctx)
	t.Log("attempt 1:", err)
	close(release)
	r.eventually("the late charge", func() bool { return b.standing() == 1 })
	v, _ := history.Read(r.ctx, r.eng.Backend(), h.Ref())
	child := workflow.RunRef{Flow: "ra-pay", ID: v.Children[0].Run}
	r.eventually("the child stops", func() bool { s := r.status(child); return s == workflow.StatusCancelled || s == workflow.StatusDone })
	r.idle(r.eng)

	refused := func(when string) {
		err := r.eng.Reset(r.ctx, h.Ref(), journal.ResetRequest{From: "pay#0"})
		if !errors.As(err, new(*journal.ForwardError)) {
			t.Fatalf("%s: the payment is made again: %v\n%s", when, err, b.text())
		}
	}
	refused("after a void nobody knows about")
	if err := r.eng.Reset(r.ctx, h.Ref(), journal.ResetRequest{From: "void#0"}); err != nil {
		t.Fatal(err)
	}
	_, _ = h.Result(r.ctx)
	refused("after the void is done")
	if n := b.standing(); n != 1 || voids.Load() != 2 {
		t.Errorf("%d charges stand after %d voids, want the late one after two under one key:\n%s", n, voids.Load(), b.text())
	}
}

// A call has two compensations, and a detached run below it charges between them:
// the refusal says that the first gave the card back, and that only the later one
// may have given that charge back.
func TestForwardChargeBetweenTwoCompensations(t *testing.T) {
	r := newRig(t)
	b := newBank()
	release := make(chan struct{})
	var late atomic.Bool
	charge := func(ctx context.Context) { k, _ := workflow.CallKey(ctx); b.charge(k) }
	tip := workflow.Define("rb-tip", func(ctx workflow.Ctx, v in) (out, error) {
		return workflow.Do(ctx, "tip", keyedFn{"tip", func(ctx context.Context, v in) (out, error) {
			if late.CompareAndSwap(false, true) {
				hold(t, release)
			}
			charge(ctx)
			return out{}, nil
		}}, v)
	})
	pay := workflow.Define("rb-pay", func(ctx workflow.Ctx, v in) (out, error) {
		if _, err := workflow.Do(ctx, "card", keyedFn{"card", func(ctx context.Context, v in) (out, error) { charge(ctx); return out{}, nil }}, v); err != nil {
			return out{}, err
		}
		_, err := workflow.Spawn(ctx, "tips", tip, []in{v}, workflow.Detach())
		return out{}, err
	})
	var couriers atomic.Int32
	order := workflow.Define("rb-order", func(ctx workflow.Ctx, v in) (out, error) {
		if _, err := workflow.Call(ctx, "pay", pay, v); err != nil {
			return out{}, err
		}
		paid, _ := workflow.LastCall(ctx)
		if err := ro(ctx, "courier", func() error {
			if couriers.Add(1) == 1 {
				return errC
			}
			return nil
		}); err != nil {
			c := workflow.Compensating(ctx, paid)
			_, _ = workflow.Do(c, "void", keyedFn{"void", func(ctx context.Context, v in) (out, error) {
				k, _ := workflow.CallKey(ctx)
				b.void(k)
				close(release)
				if !within(ctx, waitMax, func() bool { return b.standing() == 1 && r.runsOf("rb-tip")[0].Status == journal.RunDone }) {
					t.Error("the tip was not charged")
				}
				return out{}, nil
			}}, v)
			_, _ = workflow.Do(c, "points", keyedFn{"points", func(ctx context.Context, v in) (out, error) { return out{}, nil }}, v)
			return out{}, err
		}
		return out{}, nil
	})
	r.worker(r.eng, defs(tip, pay, order))
	h, _ := order.Start(r.ctx, r.eng, in{ID: "o1"})
	_, err := h.Result(r.ctx)
	t.Log("attempt 1:", err)
	r.idle(r.eng)
	err = r.eng.Reset(r.ctx, h.Ref(), journal.ResetRequest{From: "courier#0"})
	var no *journal.ForwardError
	if !errors.As(err, &no) || len(no.Why) != 2 {
		t.Fatalf("two compensations are in the way: %v", err)
	}
	// The tip was charged after the void, so only the points can have given it back.
	if s := err.Error(); !strings.Contains(s, "tip#0 may have been given back by points#0") || !strings.Contains(s, "card#0 given back by void#0") {
		t.Errorf("the list is wrong: %s\n%s", s, b.text())
	}
}

// A refund that still waits, below a child that ended: the reset that makes the
// child again is refused, and says that the refund is still at it.
func TestForwardRefundWaitsBelowAChild(t *testing.T) {
	for _, detach := range []bool{true, false} {
		t.Run(fmt.Sprint("detach ", detach), func(t *testing.T) {
			r := newRig(t)
			b := newBank()
			var phase atomic.Int32
			sig := workflow.NewSignal[in]("go")
			back := workflow.Define("rc-back", func(ctx workflow.Ctx, v in) (out, error) {
				if _, err := workflow.Wait(ctx, "bank-open", sig); err != nil {
					return out{}, err
				}
				return workflow.Do(ctx, "back", keyedFn{"back", func(ctx context.Context, v in) (out, error) {
					k, _ := workflow.CallKey(ctx)
					b.void(k)
					return out{}, nil
				}}, v)
			}, workflow.Accepts(sig))
			pay := workflow.Define("rc-pay", func(ctx workflow.Ctx, v in) (out, error) {
				if _, err := workflow.Do(ctx, "card", keyedFn{"card", func(ctx context.Context, v in) (out, error) {
					k, _ := workflow.CallKey(ctx)
					b.charge(k)
					return out{}, nil
				}}, v); err != nil {
					return out{}, err
				}
				paid, _ := workflow.LastCall(ctx)
				if err := ro(ctx, "label", func() error {
					if phase.Load() == 0 {
						return errC
					}
					return nil
				}); err != nil {
					var o []workflow.ChildOption
					o = append(o, workflow.Timeout(100*time.Millisecond))
					if detach {
						o = append(o, workflow.Detach())
					}
					_, _ = workflow.Call(workflow.Compensating(ctx, paid), "back", back, v, o...)
					return out{}, err
				}
				return out{}, nil
			})
			order := workflow.Define("rc-order", func(ctx workflow.Ctx, v in) (out, error) {
				if err := ro(ctx, "stock", func() error { return nil }); err != nil {
					return out{}, err
				}
				return workflow.Call(ctx, "pay", pay, v)
			})
			r.worker(r.eng, defs(back, pay, order))
			h, _ := order.Start(r.ctx, r.eng, in{ID: "o1"})
			_, err := h.Result(r.ctx)
			t.Log("attempt 1:", err)
			pg, err := r.eng.Query(r.ctx, backend.RunQuery{Flow: "rc-back"})
			if err != nil || len(pg.Runs) != 1 {
				t.Fatal(err, len(pg.Runs))
			}
			ref := workflow.RunRef{Flow: "rc-back", ID: pg.Runs[0].ID}
			t.Log("the refund is", r.status(ref))
			phase.Store(1)
			err = r.eng.Reset(r.ctx, h.Ref(), journal.ResetRequest{From: "stock#0"})
			if !errors.As(err, new(*journal.ForwardError)) {
				t.Fatalf("the payment is made again beside its refund: %v", err)
			}
			live := !r.status(ref).Ended()
			if live != detach {
				t.Errorf("the refund runs %v, want %v: the end of the time of its call ends it, unless it is detached", live, detach)
			}
			if live != strings.Contains(err.Error(), "which still gives something back: pay#0/back#0") {
				t.Errorf("the refund runs %v, and the refusal says: %v", live, err)
			}
		})
	}
}

// The payment of cart A started a detached run that charges later, and the new
// attempt has cart B. When both charge, the plan or a page of the runs has told of
// the one that was still alive, or the reset was refused.
func TestForwardOtherInputLeavesALiveRun(t *testing.T) {
	r := newRig(t)
	b := newBank()
	var phase atomic.Int32
	sig := workflow.NewSignal[in]("go")
	capture := workflow.Define("rd-capture", func(ctx workflow.Ctx, v in) (out, error) {
		if _, err := workflow.Wait(ctx, "shipped", sig); err != nil {
			return out{}, err
		}
		return workflow.Do(ctx, "card", keyedFn{"card", func(ctx context.Context, v in) (out, error) {
			k, _ := workflow.CallKey(ctx)
			b.charge(k)
			return out{}, nil
		}}, v)
	}, workflow.Accepts(sig))
	pay := workflow.Define("rd-pay", func(ctx workflow.Ctx, v in) (out, error) {
		_, err := workflow.Spawn(ctx, "capture", capture, []in{v}, workflow.Detach())
		return out{}, err
	})
	order := workflow.Define("rd-order", func(ctx workflow.Ctx, v in) (out, error) {
		cart, err := workflow.Run(ctx, "cart", func(context.Context) (string, error) { return []string{"A", "B"}[phase.Load()], nil }, workflow.ReadOnly())
		if err != nil {
			return out{}, err
		}
		if _, err := workflow.Call(ctx, "pay", pay, in{ID: cart}); err != nil {
			return out{}, err
		}
		return out{}, ro(ctx, "courier", func() error {
			if phase.Load() == 0 {
				return errC
			}
			return nil
		})
	})
	r.worker(r.eng, defs(capture, pay, order))
	h, _ := order.Start(r.ctx, r.eng, in{ID: "o1"})
	_, err := h.Result(r.ctx)
	t.Log("attempt 1:", err)
	phase.Store(1)
	req := journal.ResetRequest{From: "cart#0"}
	plan, perr := r.eng.PlanReset(r.ctx, h.Ref(), req)
	t.Logf("plan: %q %v", plan.Notes, perr)
	if err := r.eng.Reset(r.ctx, h.Ref(), req); err != nil {
		if t.Log("refused", err); !errors.As(err, new(*journal.ForwardError)) {
			t.Errorf("the reset is refused for another reason: %v", err)
		}
		return
	}
	if _, err := h.Result(r.ctx); err != nil {
		t.Fatal(err)
	}
	for _, x := range r.runsOf("rd-capture") {
		if err := workflow.Send(r.ctx, r.eng, workflow.RunRef{Flow: "rd-capture", ID: x.ID}, sig, in{}); err != nil && !errors.Is(err, workflow.ErrRunEnded) {
			t.Error(err)
		}
	}
	r.idle(r.eng)
	told := strings.Contains(strings.Join(plan.Notes, "\n"), "pay#0")
	all, _ := history.All(r.ctx, r.eng.Backend(), h.Ref())
	page := ""
	for _, v := range all {
		for _, x := range v.Records {
			if x.Kind == journal.KindEvent {
				page += v.Flow + ": " + string(x.Output) + "\n"
			}
		}
		for _, p := range v.Past {
			for _, x := range p.Records {
				if x.Kind == journal.KindEvent {
					page += v.Flow + " (past): " + string(x.Output) + "\n"
				}
			}
		}
	}
	t.Logf("pages:\n%s", page)
	if n := b.standing(); n > 1 && !told && !strings.Contains(page, "another input") {
		t.Errorf("%d charges stand and nobody was asked or told:\n%s", n, b.text())
	}
}

// Nothing about the refund is detached; the payment is, and its caller stopped
// waiting for it. A reset from the top finds the refund all the same.
func TestForwardRefundWaitsBelowADetachedPayment(t *testing.T) {
	r := newRig(t)
	b := newBank()
	var phase atomic.Int32
	sig := workflow.NewSignal[in]("go")
	back := workflow.Define("re-back", func(ctx workflow.Ctx, v in) (out, error) {
		if _, err := workflow.Wait(ctx, "bank-open", sig); err != nil {
			return out{}, err
		}
		return workflow.Do(ctx, "back", bankAct("back", b.void), v)
	}, workflow.Accepts(sig))
	pay := workflow.Define("re-pay", func(ctx workflow.Ctx, v in) (out, error) {
		if _, err := workflow.Do(ctx, "card", bankAct("card", b.charge), v); err != nil {
			return out{}, err
		}
		paid, _ := workflow.LastCall(ctx)
		if err := ro(ctx, "label", func() error {
			if phase.Load() == 0 {
				return errC
			}
			return nil
		}); err != nil {
			_, _ = workflow.Call(workflow.Compensating(ctx, paid), "back", back, v)
			return out{}, err
		}
		return out{}, nil
	})
	order := workflow.Define("re-order", func(ctx workflow.Ctx, v in) (out, error) {
		if err := ro(ctx, "stock", func() error { return nil }); err != nil {
			return out{}, err
		}
		return workflow.Call(ctx, "pay", pay, v, workflow.Detach(), workflow.Timeout(100*time.Millisecond))
	})
	top := workflow.Define("re-top", func(ctx workflow.Ctx, v in) (out, error) { return workflow.Call(ctx, "order", order, v) })
	r.worker(r.eng, defs(back, pay, order, top))
	h, err := top.Start(r.ctx, r.eng, in{ID: "o1"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = h.Result(r.ctx)
	t.Log("attempt 1:", err)
	phase.Store(1)
	err = r.eng.Reset(r.ctx, h.Ref(), journal.ResetRequest{From: "order#0"})
	if !errors.As(err, new(*journal.ForwardError)) || !strings.Contains(err.Error(), "which still gives something back: order#0/pay#0/back#0") {
		t.Errorf("the refund below the detached payment is not told of: %v\n%s", err, b.text())
	}
}
