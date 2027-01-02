package engine_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// Attempt 1 of pay charged through a run below it, and its new attempt has no such
// run: a reset over the order's compensation still counts that charge as standing,
// and is refused. "plain" is the control, with the same charge made by a Do of pay
// itself.
func TestAGrandchildOfAnEarlierAttempt(t *testing.T) {
	for _, way := range []string{"plain", "grandchild", "bodychild"} {
		t.Run(way, func(t *testing.T) {
			var phase atomic.Int32
			r := newRig(t)
			card := &keyedCard{charges: map[string]int{}}
			charge := workflow.Define("rv-charge", func(ctx workflow.Ctx, v in) (out, error) {
				if way == "bodychild" {
					return card.Run(ctx, v)
				}
				return workflow.Do(ctx, "card", card, v)
			})
			pay := workflow.Define("rv-pay", func(ctx workflow.Ctx, v in) (out, error) {
				q, err := workflow.Run(ctx, "quote", func(context.Context) (string, error) {
					if phase.Load() == 0 {
						return "100", nil
					}
					return "90", nil
				})
				if err != nil {
					return out{}, err
				}
				var o out
				if way == "plain" {
					o, err = workflow.Do(ctx, "card-"+q, card, in{ID: q})
				} else {
					o, err = workflow.Call(ctx, "charge", charge, in{ID: q})
				}
				if err != nil {
					return out{}, err
				}
				_, err = workflow.Run(ctx, "label", func(context.Context) (out, error) {
					if phase.Load() == 0 {
						return out{}, workflow.Permanent(errors.New("no label"))
					}
					return out{}, nil
				})
				return o, err
			})
			order := workflow.Define("rv-order", func(ctx workflow.Ctx, v in) (out, error) {
				paid, err := workflow.Call(ctx, "pay", pay, v)
				if err != nil {
					return out{}, err
				}
				ref, _ := workflow.LastCall(ctx)
				_, err = workflow.Run(ctx, "courier", func(context.Context) (out, error) {
					if phase.Load() < 2 {
						return out{}, workflow.Permanent(errors.New("no courier"))
					}
					return out{N: 1}, nil
				})
				if err != nil {
					_, _ = workflow.Run(workflow.Compensating(ctx, ref), "void", func(context.Context) (out, error) { return paid, nil })
				}
				return out{}, err
			})
			r.worker(r.eng, defs(charge, pay, order))
			h, err := order.Start(r.ctx, r.eng, in{ID: "o1"})
			if err != nil {
				t.Fatal(err)
			}
			_, e1 := h.Result(r.ctx)
			phase.Store(1)
			if err := r.eng.Reset(r.ctx, h.Ref(), journal.ResetRequest{From: "pay#0"}); err != nil {
				t.Fatal(err)
			}
			_, e2 := h.Result(r.ctx)
			phase.Store(2)
			plan, perr := r.eng.PlanReset(r.ctx, h.Ref(), journal.ResetRequest{From: "courier#0"})
			re := r.eng.Reset(r.ctx, h.Ref(), journal.ResetRequest{From: "courier#0"})
			_, e3 := h.Result(r.ctx)
			card.mu.Lock()
			defer card.mu.Unlock()
			t.Logf("%v; %v; plan from=%q notes=%v unknown=%v err=%v; reset: %v; %v; charges %v", e1, e2, plan.From, plan.Notes, plan.Unknown, perr, re, e3, card.charges)
			if !errors.Is(re, workflow.ErrMisuse) {
				t.Errorf("reset over the charge of attempt 1 that stands: %v, want ErrMisuse; %d charges", re, len(card.charges))
			}
			var no *journal.ForwardError
			if !errors.As(re, &no) || !slices.ContainsFunc(no.Effects, func(e journal.Effect) bool {
				return e.State == journal.EffectStands && (strings.HasPrefix(e.Key, "card") || e.Key == "~body")
			}) {
				t.Errorf("the refusal names no charge that stands: %v", re)
			}
		})
	}
}

// The child charged in generation 1, continued as new, ended done, and was
// voided by its parent. The compensation speaks for its whole last attempt.
func TestACompensatedChildThatContinued(t *testing.T) {
	for _, cont := range []bool{false, true} {
		r := newRig(t)
		card := &keyedCard{charges: map[string]int{}}
		type st = in
		var self workflow.Flow[in, out]
		pay := workflow.Define("rc-pay", func(ctx workflow.Ctx, v st) (out, error) {
			if v.ID == "second" {
				return out{N: 1}, nil
			}
			o, err := workflow.Do(ctx, "charge", card, v)
			if err == nil && cont {
				return out{}, self.ContinueAsNew(ctx, st{ID: "second"})
			}
			return o, err
		})
		self = pay
		var ok atomic.Bool
		order := workflow.Define("rc-order", func(ctx workflow.Ctx, v in) (out, error) {
			paid, err := workflow.Call(ctx, "pay", pay, v)
			if err != nil {
				return out{}, err
			}
			ref, _ := workflow.LastCall(ctx)
			_, err = workflow.Run(ctx, "courier", func(context.Context) (out, error) {
				if !ok.Load() {
					return out{}, workflow.Permanent(errors.New("no courier"))
				}
				return out{}, nil
			})
			if err != nil {
				_, _ = workflow.Run(workflow.Compensating(ctx, ref), "void", func(context.Context) (out, error) { return paid, nil })
			}
			return out{}, err
		})
		r.worker(r.eng, defs(pay, order))
		h, err := order.Start(r.ctx, r.eng, in{ID: "o1"})
		if err != nil {
			t.Fatal(err)
		}
		_, e1 := h.Result(r.ctx)
		ok.Store(true)
		re := r.eng.Reset(r.ctx, h.Ref(), journal.ResetRequest{From: "courier#0"})
		t.Logf("continued=%v: %v; reset %v", cont, e1, re)
		var no *journal.ForwardError
		if !errors.As(re, &no) {
			t.Fatalf("continued=%v: a reset over a refund: %v", cont, re)
		}
		if len(no.Effects) == 0 {
			t.Errorf("continued=%v: the refusal does not list what was given back", cont)
		}
		for _, e := range no.Effects {
			if e.State != journal.EffectGivenBack {
				t.Errorf("continued=%v: the child was fully compensated by its parent, and the list says %v", cont, e)
			}
		}
	}
}

// loose is a provider with no key: try 1 loses its reply after it acted, try 2
// says a definite no.
type loose struct{ n, acted atomic.Int32 }

func (c *loose) Name() string { return "card.refund" }
func (c *loose) Run(context.Context, in) (out, error) {
	if c.n.Add(1) == 1 {
		c.acted.Add(1)
		return out{}, errors.New("reply lost")
	}
	return out{}, workflow.Permanent(errors.New("already refunded"))
}

// A refund whose first try may have acted and whose second says no is no definite
// no: the order may not be reset past it and ship on a charge that may have been
// given back. The refund is an action without a key, in the order, in a child, or
// as the child's own body.
func TestAnUnknownTryThenANo(t *testing.T) {
	for _, way := range []string{"direct", "child-do", "job"} {
		t.Run(way, func(t *testing.T) {
			r := newRig(t)
			card := &keyedCard{charges: map[string]int{}}
			lo := &loose{}
			refund := workflow.Define("ru-refund", func(ctx workflow.Ctx, v in) (out, error) {
				if way == "job" {
					return lo.Run(ctx, v)
				}
				return workflow.Do(ctx, "refund", lo, v)
			}, workflow.Retry(workflow.RetryPolicy{Attempts: 4, Initial: time.Millisecond}), workflow.JobRetry(workflow.RetryPolicy{Attempts: 4, Initial: time.Millisecond}))
			var ok atomic.Bool
			var definite atomic.Bool
			var shipped atomic.Int32
			order := workflow.Define("ru-order", func(ctx workflow.Ctx, v in) (out, error) {
				if _, err := workflow.Do(ctx, "charge", card, v); err != nil {
					return out{}, err
				}
				ref, _ := workflow.LastCall(ctx)
				_, err := workflow.Run(ctx, "courier", func(context.Context) (out, error) {
					if !ok.Load() {
						return out{}, workflow.Permanent(errors.New("no courier"))
					}
					shipped.Add(1)
					return out{}, nil
				})
				if err != nil {
					if way == "direct" {
						_, _ = workflow.Do(workflow.Compensating(ctx, ref), "refund", lo, v, workflow.Retry(workflow.RetryPolicy{Attempts: 4, Initial: time.Millisecond}))
					} else {
						_, _ = workflow.Call(workflow.Compensating(ctx, ref), "refund", refund, v)
					}
				}
				return out{}, err
			})
			r.worker(r.eng, defs(refund, order))
			h, err := order.Start(r.ctx, r.eng, in{ID: "o1"})
			if err != nil {
				t.Fatal(err)
			}
			_, e1 := h.Result(r.ctx)
			snap, err := r.be.Snapshot(r.ctx, h.Ref().ID)
			if err != nil {
				t.Fatal(err)
			}
			refunds := 0
			for _, rc := range snap.Records {
				t.Logf("record %s status=%v definite=%v compensates=%q", rc.Key, rc.Status, rc.Definite, rc.Compensates)
				if strings.HasPrefix(rc.Key, "refund") {
					refunds++
					definite.Store(rc.Declined())
				}
			}
			ok.Store(true)
			re := r.eng.Reset(r.ctx, h.Ref(), journal.ResetRequest{From: "courier#0"})
			var e2 error
			if re == nil {
				_, e2 = h.Result(r.ctx)
			}
			t.Logf("%s: %v; reset %v; %v; definite=%v tries=%d acted=%d shipped=%d charges=%v", way, e1, re, e2, definite.Load(), lo.n.Load(), lo.acted.Load(), shipped.Load(), card.charges)
			if lo.n.Load() < 2 {
				t.Fatal("no second try: the story did not happen")
			}
			if refunds != 1 {
				t.Errorf("the order has %d records of its refund, want 1", refunds)
			}
			if re != nil && !errors.As(re, new(*journal.ForwardError)) {
				t.Errorf("the reset is refused for another reason: %v", re)
			}
			if definite.Load() {
				t.Errorf("a refund that may have happened is told as a definite no")
			}
			if re == nil && shipped.Load() == 1 && len(card.charges) == 1 {
				t.Errorf("shipped on a charge that was given back")
			}
		})
	}
}

// A parent waits for a child that is still stopping, and the child's worker dies
// while no live worker serves the version it is pinned to: the parent comes due all
// the same.
func TestADeadChildNobodyServes(t *testing.T) {
	r := newFakeRig(t)
	claim := func(flow string, v int) []backend.Claimed {
		cs, _, err := r.be.Claim(r.ctx, backend.ClaimRequest{Node: "n", Max: 5, Lease: time.Minute, LiveWithin: time.Hour,
			Flows: map[string]backend.ServedFlow{flow: {Versions: []backend.ServedVersion{{Version: v}}}}})
		if err != nil {
			t.Fatal(err)
		}
		return cs
	}
	mk := func(id journal.RunID, flow, key string) backend.NewRun {
		return backend.NewRun{ID: id, Flow: flow, Key: key, Instance: journal.NewInstanceID(), Version: 1, Input: []byte(`{}`), InputFP: "sha256:x", Codec: "json", KeyHash: "sha256"}
	}
	pid := journal.NewRunID()
	if _, err := r.be.Create(r.ctx, mk(pid, "par", "p")); err != nil {
		t.Fatal(err)
	}
	child := func(c backend.Claimed) backend.NewRun {
		nr := mk(journal.NewRunID(), "kid", "kkey")
		nr.ParentLease = c.Lease
		nr.Parent = &journal.Parent{Run: pid, Address: journal.Address{Instance: c.Begun.Instance, Attempt: c.Begun.Attempt, Key: "c#0"}.String(), Identity: "kkey"}
		return nr
	}
	begin := func() backend.Claimed {
		cs := claim("par", 1)
		if len(cs) != 1 {
			t.Fatalf("parent not due: %d", len(cs))
		}
		if err := r.be.Put(r.ctx, pid, cs[0].Lease, journal.Record{Key: "c#0", ID: "c", Kind: journal.KindCall, Status: journal.StatusWaiting, Attempt: cs[0].Begun.Attempt}); err != nil {
			t.Fatal(err)
		}
		return cs[0]
	}
	c1 := begin()
	if _, err := r.be.Create(r.ctx, child(c1)); err != nil {
		t.Fatal(err)
	}
	kc := claim("kid", 1) // the child runs, on a worker of version 1
	if len(kc) != 1 {
		t.Fatal("child not claimed")
	}
	r.advance(50 * time.Second)
	if _, err := r.be.Settle(r.ctx, c1.Lease, journal.Settlement{Run: pid, Status: journal.RunFailed, Err: &journal.SavedError{Msg: "x"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := r.be.Renew(r.ctx, kc[0].Row.ID, kc[0].Lease, time.Minute); err != nil {
		t.Fatal(err)
	}
	if err := r.eng.Reset(r.ctx, workflow.RunRef{ID: pid}, journal.ResetRequest{From: "c#0"}); err != nil {
		t.Fatal(err)
	}
	c2 := begin()
	got, err := r.be.Create(r.ctx, child(c2))
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("start again: %+v", got)
	if _, err := r.be.Settle(r.ctx, c2.Lease, journal.Settlement{Run: pid, Status: journal.RunWaiting, Waits: []journal.Waiting{{Kind: journal.KindCall, Key: "c#0"}}}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 48; i++ { // two days; workers of the new version poll
		r.advance(time.Hour)
		if n := len(claim("kid", 2)); n != 0 {
			t.Fatal("claimed by another version")
		}
		if cs := claim("par", 1); len(cs) == 1 {
			t.Logf("parent due after %d h", i+1)
			return
		}
	}
	k, _ := r.be.Get(r.ctx, workflow.RunRef{ID: kc[0].Row.ID})
	p, _ := r.be.Get(r.ctx, workflow.RunRef{ID: pid})
	if _, err := r.be.Cancel(r.ctx, kc[0].Row.ID); err != nil {
		t.Fatal(err)
	}
	t.Logf("a person's Cancel of the child makes the parent due: %v", len(claim("par", 1)) == 1)
	t.Errorf("two days on: parent %s, child %s with a lease that lapsed: the parent waits for ever", p.Status, k.Status)
}

// The plan of a reset with the NextKey of a child says that what the child did
// stands and is done again.
func TestThePlanTellsWhatNextKeyRepeats(t *testing.T) {
	for _, way := range []string{"do", "job"} {
		t.Run(way, func(t *testing.T) {
			r := newRig(t)
			card := &keyedCard{charges: map[string]int{}}
			pay := workflow.Define("rn-pay", func(ctx workflow.Ctx, v in) (out, error) {
				if way == "job" {
					return card.Run(ctx, v)
				}
				return workflow.Do(ctx, "charge", card, v)
			})
			order := workflow.Define("rn-order", func(ctx workflow.Ctx, v in) (out, error) {
				if _, err := workflow.Call(ctx, "pay", pay, v); err != nil {
					return out{}, err
				}
				return out{}, errors.New("x")
			})
			r.worker(r.eng, defs(pay, order))
			h, _ := order.Start(r.ctx, r.eng, in{ID: "o"})
			_, _ = h.Result(r.ctx)
			p, err := r.eng.PlanReset(r.ctx, h.Ref(), journal.ResetRequest{From: "pay#0", NextKey: []string{"pay#0"}})
			t.Logf("notes %v err %v", p.Notes, err)
			what := map[string]string{"do": "charge#0", "job": "what its body did"}[way]
			if says := what + " of it is done, and is made again under a new key"; err != nil || !strings.Contains(strings.Join(p.Notes, "\n"), says) {
				t.Errorf("the plan says %q, %v; want %q", p.Notes, err, says)
			}
		})
	}
}

// So does the plan when the child's last attempt did not say whether it charged
// ("unknown"), and when an attempt before it charged and the last one was refused
// ("earlier").
func TestThePlanTellsOfUnknownAndEarlierCharges(t *testing.T) {
	for _, way := range []string{"unknown", "earlier"} {
		t.Run(way, func(t *testing.T) {
			var phase atomic.Int32
			icp := func(ctx context.Context, q workflow.StartRequest, next startNext) (workflow.RunRef, error) {
				if q.Flow == "rm-pay" && phase.Load() == 1 {
					return workflow.RunRef{}, errBlocked
				}
				return next(ctx, q)
			}
			r := newRig(t, engine.InterceptStart(icp))
			card := &keyedCard{charges: map[string]int{}}
			pay := workflow.Define("rm-pay", func(ctx workflow.Ctx, v in) (out, error) {
				if way == "unknown" {
					return workflow.Do(ctx, "charge", &loose{}, v)
				}
				return workflow.Do(ctx, "charge", card, v)
			})
			order := workflow.Define("rm-order", func(ctx workflow.Ctx, v in) (out, error) {
				_, err := workflow.Call(ctx, "pay", pay, v)
				if err == nil {
					err = errors.New("later step")
				}
				return out{}, err
			})
			r.worker(r.eng, defs(pay, order))
			h, _ := order.Start(r.ctx, r.eng, in{ID: "o"})
			_, _ = h.Result(r.ctx)
			if way == "earlier" {
				phase.Store(1)
				if err := r.eng.Reset(r.ctx, h.Ref(), journal.ResetRequest{From: "pay#0"}); err != nil {
					t.Fatal(err)
				}
				_, _ = h.Result(r.ctx)
			}
			p, err := r.eng.PlanReset(r.ctx, h.Ref(), journal.ResetRequest{From: "pay#0", NextKey: []string{"pay#0"}})
			t.Logf("notes %v err %v", p.Notes, err)
			if notes := strings.Join(p.Notes, "\n"); err != nil || !strings.Contains(notes, "charge#0") || !strings.Contains(notes, "under a new key") {
				t.Errorf("the plan of NextKey(pay#0) says %q, %v; want what becomes of the charge that stands or may", notes, err)
			}
		})
	}
}
