package engine_test

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/history"
	"github.com/ubgo/workflow/journal"
)

// A plan of a reset is a forecast: a run may go on between it and the call that
// is made again. These are the questions only the write that makes the new child
// can ask, and an operator who follows its words to the letter.

var offers = regexp.MustCompile(`reset run (\S+) from (\S+) with (?:NextKey\(([^)]*)\))?(?: and )?(KeepDone)?(?: and )?(DropSignals)?`)

type offer struct {
	run journal.RunID
	req journal.ResetRequest
}

// offered are the whole requests a stop writes out.
func offered(msg string) (out []offer) {
	names := func(s string) (out []string) {
		for _, q := range strings.Split(s, ", ") {
			if q != "" {
				out = append(out, strings.Trim(q, `"`))
			}
		}
		return out
	}
	for _, m := range offers.FindAllStringSubmatch(msg, -1) {
		out = append(out, offer{journal.RunID(m[1]), journal.ResetRequest{From: m[2], NextKey: names(m[3]), KeepDone: m[4] != "", DropSignals: m[5] != ""}})
	}
	return out
}

// The operator resets the order while the payment's pass still runs. The plan
// finds nothing to ask about; the pass then gives back what its payment charged
// last, and stops. The payment is not made again: the order stops, and names what
// its first attempt charged, which stands. A new order is the way on.
func TestAChildThatWentOnAfterTheReset(t *testing.T) {
	r := newRig(t)
	card, back := &keyedCard{charges: map[string]int{}}, &keyedCard{charges: map[string]int{}}
	var phase, armed atomic.Int32
	var ref workflow.RunRef
	var resetErr error
	fails := func(when int32) func(context.Context) (out, error) {
		return func(context.Context) (out, error) {
			if phase.Load() == when {
				return out{}, workflow.Permanent(errors.New("no"))
			}
			return out{}, nil
		}
	}
	charge := workflow.Define("jd-charge", func(ctx workflow.Ctx, v in) (out, error) {
		q, err := workflow.Run(ctx, "quote", func(context.Context) (string, error) { return fmt.Sprint(90 + 10*(phase.Load()%2)), nil }, workflow.ReadOnly())
		if err != nil {
			return out{}, err
		}
		o, err := workflow.Do(ctx, "card", card, in{ID: q})
		if err != nil {
			return out{}, err
		}
		_, err = workflow.Run(ctx, "label", fails(0), workflow.ReadOnly())
		return o, err
	})
	pay := workflow.Define("jd-pay", func(ctx workflow.Ctx, v in) (out, error) {
		o, err := workflow.Call(ctx, "charge", charge, v)
		if err != nil {
			return out{}, err
		}
		paid, _ := workflow.LastCall(ctx)
		if _, err = workflow.Run(ctx, "courier", func(ctx context.Context) (out, error) {
			if phase.Load() == 1 && armed.CompareAndSwap(0, 1) {
				within(r.ctx, waitMax, func() bool { // the order's own pass may not have parked yet
					resetErr = r.eng.Reset(r.ctx, ref, journal.ResetRequest{From: "pay#0"})
					return !errors.Is(resetErr, journal.ErrLeaseLost)
				})
			}
			return fails(1)(ctx)
		}, workflow.ReadOnly()); err != nil {
			_, _ = workflow.Do(workflow.Compensating(ctx, paid), "back", back, in{ID: "x"})
			phase.Store(2)
			return out{}, err
		}
		return o, nil
	})
	order := workflow.Define("jd-order", func(ctx workflow.Ctx, v in) (out, error) { return workflow.Call(ctx, "pay", pay, v) })
	r.worker(r.eng, defs(charge, pay, order))
	h, err := order.Start(r.ctx, r.eng, in{ID: "o1"})
	if err != nil {
		t.Fatal(err)
	}
	ref = h.Ref()
	_, _ = h.Result(r.ctx)
	phase.Store(1)
	if err := r.eng.Reset(r.ctx, ref, journal.ResetRequest{From: "pay#0"}); err != nil {
		t.Fatal(err)
	}
	said := r.asks(ref)
	if resetErr != nil || card.keys() != 2 {
		t.Fatalf("the reset during the pass: %v; %d charges", resetErr, card.keys())
	}
	for _, part := range []string{"pay#0/back#0", "gave back charge#0", "pay#0/charge#0/card#0 (attempt 1) stands", "pay#0/charge#0/card#0 (attempt 2) given back by pay#0/back#0", "start a new run"} {
		if !strings.Contains(said, part) {
			t.Errorf("it does not say %q: %s", part, said)
		}
	}
	if all := offered(said); len(all) != 0 {
		t.Fatalf("it offers a reset: %+v\n%s", all, said)
	}
	if err := r.eng.Reset(r.ctx, ref, journal.ResetRequest{From: "pay#0", NextKey: []string{"pay#0"}}); !errors.Is(err, workflow.ErrMisuse) {
		t.Fatalf("a payment that was given back is made again: %v", err)
	}
	again, err := order.Start(r.ctx, r.eng, in{ID: "o2"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := again.Result(r.ctx); err != nil {
		t.Fatal(err)
	}
	if n := card.keys(); n != 3 {
		t.Errorf("%d charges, want the new order's beside the two", n)
	}
}

// A new child waits for the one it replaces, and asks about what that one did
// until it stopped. The run that asks was reset alone, so its own caller, which
// waits for it, stops too and offers a way on of its own.
func TestANewChildWaitsForTheOldOne(t *testing.T) {
	for i, who := range []string{"the child", "its caller"} {
		t.Run(who, func(t *testing.T) {
			ns := &notices{}
			r := newRig(t, engine.Observe(ns.observe))
			card := &keyedCard{charges: map[string]int{}}
			entered, release := make(chan struct{}, 8), make(chan struct{})
			job := workflow.Define("jd-job", func(ctx workflow.Ctx, v in) (out, error) {
				k, _ := workflow.CallKey(ctx)
				entered <- struct{}{}
				hold(t, release)
				card.mu.Lock()
				defer card.mu.Unlock()
				card.charges[k]++
				return out{N: 1}, nil
			})
			kid := workflow.Define("jd-kid", func(ctx workflow.Ctx, v in) (out, error) { return workflow.Call(ctx, "job", job, v) })
			top := workflow.Define("jd-top", func(ctx workflow.Ctx, v in) (out, error) { return workflow.Call(ctx, "kid", kid, v) })
			r.worker(r.eng, defs(job, kid, top))
			h, err := top.Start(r.ctx, r.eng, in{ID: "o1"})
			if err != nil {
				t.Fatal(err)
			}
			recv(t, entered, "the job")
			v, err := history.Read(r.ctx, r.eng.Backend(), h.Ref())
			if err != nil || len(v.Children) != 1 {
				t.Fatal(v.Children, err)
			}
			child := workflow.RunRef{Flow: "jd-kid", ID: v.Children[0].Run}
			r.eventually("the child waits", func() bool { return r.status(child) == workflow.StatusWaiting })
			req := journal.ResetRequest{From: "job#0", NextKey: []string{"job#0"}}
			plan, err := r.eng.PlanReset(r.ctx, child, req)
			if err != nil || !strings.Contains(strings.Join(plan.Notes, "\n"), "is asked to stop") {
				t.Fatalf("the plan: %q, %v", plan.Notes, err)
			}
			if err := r.eng.Reset(r.ctx, child, req); err != nil {
				t.Fatal(err)
			}
			r.eventually("the call parks on the old job", func() bool {
				row, err := r.eng.Get(r.ctx, child)
				return err == nil && row.Status == journal.RunWaiting
			})
			if page, err := r.eng.Query(r.ctx, backend.RunQuery{Flow: "jd-job"}); err != nil || len(page.Runs) != 1 {
				t.Fatalf("%d jobs while the first still runs, want 1 (%v)", len(page.Runs), err)
			}
			close(release)
			if all := offered(r.asks(child)); len(all) != 1 || all[0].run != child.ID {
				t.Fatalf("the child's ways on: %+v", all)
			}
			said := r.asks(h.Ref())
			all := offered(said)
			if len(all) != 2 || all[0].run != child.ID || all[1].run != h.Ref().ID || fmt.Sprint(all[1].req.NextKey) != "[kid#0]" {
				t.Fatalf("the caller's ways on: %+v\n%s", all, said)
			}
			of := map[journal.RunID]workflow.RunRef{child.ID: child, h.Ref().ID: h.Ref()}
			if err := r.eng.Reset(r.ctx, of[all[i].run], all[i].req); err != nil {
				t.Fatalf("a way on: %v\n%s", err, said)
			}
			if _, err := h.Result(r.ctx); err != nil {
				t.Fatal(err)
			}
			if n := ns.count("", journal.RunCreated); n > 0 {
				t.Errorf("%d notices of a run that nobody made", n)
			}
			if card.keys() != 2 {
				t.Errorf("charges %v, want the first and the one said yes to", card.charges)
			}
		})
	}
}

// A child charges and ends after an operator read the plan, and before the reset. The mark
// of the plan has the reset refused, and a new plan names the charge. Without a mark the yes
// of NextKey covers the charge that nobody saw.
func TestAResetIsRefusedWhenAChildChargedAfterThePlan(t *testing.T) {
	r := newRig(t)
	card := &keyedCard{charges: map[string]int{}}
	entered, release := make(chan struct{}, 8), make(chan struct{})
	kid := workflow.Define("jd-late", func(ctx workflow.Ctx, v in) (out, error) {
		if _, err := workflow.Run(ctx, "stock", func(context.Context) (out, error) {
			entered <- struct{}{}
			hold(t, release)
			return out{}, nil
		}, workflow.ReadOnly()); err != nil {
			return out{}, err
		}
		return workflow.Do(ctx, "card", card, v)
	})
	top := workflow.Define("jd-order2", func(ctx workflow.Ctx, v in) (out, error) { return workflow.Call(ctx, "pay", kid, v) })
	r.worker(r.eng, defs(kid, top))
	h, err := top.Start(r.ctx, r.eng, in{ID: "o1"})
	if err != nil {
		t.Fatal(err)
	}
	recv(t, entered, "the child")
	r.eventually("the order waits for its child", func() bool { return r.status(h.Ref()) == workflow.StatusWaiting })
	req := journal.ResetRequest{From: "pay#0", NextKey: []string{"pay#0"}}
	look := func() (journal.ResetRequest, string) {
		plan, err := r.eng.PlanReset(r.ctx, h.Ref(), req)
		if err != nil {
			t.Fatal(err)
		}
		seen := req
		seen.Seen = plan.Mark
		return seen, strings.Join(plan.Notes, "\n")
	}
	early, says := look()
	row, err := r.eng.Get(r.ctx, h.Ref())
	if err != nil {
		t.Fatal(err)
	}
	close(release)
	if _, err := h.Result(r.ctx); err != nil {
		t.Fatal(err)
	}
	at := engine.RunAt{Attempt: row.Attempt, Generation: row.Generation}
	if err := r.eng.ResetAt(r.ctx, h.Ref(), early, at); !errors.Is(err, journal.ErrPlanChanged) {
		t.Fatalf("a reset with the plan from before the charge: %v", err)
	}
	if now, err := r.eng.Get(r.ctx, h.Ref()); err != nil || now.Attempt != row.Attempt || card.keys() != 1 {
		t.Fatalf("the refused reset left attempt %d and %d charges (%v)", now.Attempt, card.keys(), err)
	}
	late, names := look()
	if err := r.eng.ResetAt(r.ctx, h.Ref(), late, at); err != nil {
		t.Fatal(err)
	}
	if _, err := h.Result(r.ctx); err != nil {
		t.Fatalf("setting: the order asks: %v", err)
	}
	if card.keys() != 2 {
		t.Fatalf("setting: charges %v, want one of each child", card.charges)
	}
	if !strings.Contains(says, "When it ends before the reset is made, your yes covers all that it did: plan again once it has ended") {
		t.Errorf("the plan of a child that still runs says %q", says)
	}
	if !strings.Contains(names, "card#0 of it is done, and is made again under a new key") {
		t.Errorf("the plan made after the charge says %q", names)
	}
}

// Prune keeps the children of a run that lives, so a run that is reset again and
// again beside it is never asked about a child that "is gone".
func TestPruneMakesNoFalseAlarm(t *testing.T) {
	r := newRig(t)
	card := &keyedCard{charges: map[string]int{}}
	var tries atomic.Int32
	pay := workflow.Define("pr-pay", func(ctx workflow.Ctx, v in) (out, error) { return workflow.Do(ctx, "charge", card, v) })
	order := workflow.Define("pr-order", func(ctx workflow.Ctx, v in) (out, error) {
		if _, err := workflow.Call(ctx, "pay", pay, v); err != nil {
			return out{}, err
		}
		g, err := workflow.Spawn(ctx, "more", pay, []in{{ID: "a"}, {ID: "b"}})
		if err != nil {
			return out{}, err
		}
		if _, err := workflow.Wait(ctx, "all", g.Done()); err != nil {
			return out{}, err
		}
		return workflow.Run(ctx, "ship", func(context.Context) (out, error) {
			if tries.Add(1) < 6 {
				return out{}, workflow.Permanent(errors.New("no courier"))
			}
			return out{}, nil
		}, workflow.ReadOnly())
	})
	r.worker(r.eng, defs(pay, order))
	old, err := pay.Start(r.ctx, r.eng, in{ID: "old"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := old.Result(r.ctx); err != nil {
		t.Fatal(err)
	}
	h, err := order.Start(r.ctx, r.eng, in{ID: "o1"})
	if err != nil {
		t.Fatal(err)
	}
	pruned := 0
	for i := range 6 {
		_, err := h.Result(r.ctx)
		if err == nil {
			break
		}
		n, perr := r.eng.Prune(r.ctx, time.Now().Add(time.Hour), 100)
		if perr != nil {
			t.Fatal(perr)
		}
		if pruned += n; i == 0 {
			if v, err := history.Read(r.ctx, r.eng.Backend(), h.Ref()); err != nil || len(v.Children) != 3 {
				t.Fatalf("the order has children %v (%v)", v.Children, err)
			}
		}
		from := []string{"pay#0", journal.FromStart, "more#0"}[i%3]
		if err := r.eng.Reset(r.ctx, h.Ref(), journal.ResetRequest{From: from}); err != nil {
			t.Fatalf("reset %d from %s, after a prune: %v", i, from, err)
		}
	}
	if s := r.status(h.Ref()); s != workflow.StatusDone || card.keys() != 4 {
		t.Errorf("the order is %s with %d charges, want it done with 4", s, card.keys())
	}
	if pruned == 0 {
		t.Error("nothing was pruned: the case proves nothing")
	}
}

// An order is never charged twice without a person who said so. Attempt 1: pay
// charges the card, the courier fails for good. The operator
// resets from pay#0. Attempt 2: pay does not charge (its start is refused, or,
// the control, it fails before its charge) and the order voids what pay
// returned: nothing. Reset from pay#0 again, the obstacle gone.
func TestNoSecondChargeAfterARefusal(t *testing.T) {
	for _, refuse := range []bool{false, true} {
		var phase atomic.Int32
		icp := func(ctx context.Context, q workflow.StartRequest, next startNext) (workflow.RunRef, error) {
			if refuse && q.Flow == "sc-pay" && phase.Load() == 1 {
				return workflow.RunRef{}, errBlocked
			}
			return next(ctx, q)
		}
		r := newRig(t, engine.InterceptStart(icp))
		card := &keyedCard{charges: map[string]int{}}
		pay := workflow.Define("sc-pay", func(ctx workflow.Ctx, v in) (out, error) {
			if _, err := workflow.Run(ctx, "risk", func(context.Context) (out, error) {
				if phase.Load() == 1 {
					return out{}, workflow.Permanent(errors.New("risk check down"))
				}
				return out{}, nil
			}); err != nil {
				return out{}, err
			}
			return workflow.Do(ctx, "charge", card, v)
		})
		order := workflow.Define("sc-order", func(ctx workflow.Ctx, v in) (out, error) {
			paid, err := workflow.Call(ctx, "pay", pay, v)
			ref, _ := workflow.LastCall(ctx)
			if err != nil {
				_, _ = workflow.Run(workflow.Compensating(ctx, ref), "void", func(context.Context) (out, error) { return paid, nil }) // nothing was returned: nothing to void
				return out{}, err
			}
			return workflow.Run(ctx, "courier", func(context.Context) (out, error) {
				if phase.Load() == 0 {
					return out{}, workflow.Permanent(errors.New("no courier"))
				}
				return out{N: 1}, nil
			})
		})
		r.worker(r.eng, defs(pay, order))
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
		re := r.eng.Reset(r.ctx, h.Ref(), journal.ResetRequest{From: "pay#0"})
		_, e3 := h.Result(r.ctx)
		card.mu.Lock()
		t.Logf("refused=%v: %v; %v; reset: %v; %v; charges %v", refuse, e1, e2, re, e3, card.charges)
		if !errors.Is(re, workflow.ErrMisuse) {
			t.Errorf("refused=%v: the reset over a charge that stands: %v, want ErrMisuse", refuse, re)
		}
		if len(card.charges) > 1 {
			t.Errorf("refused=%v: the customer was charged %d times for one order, and no reset was refused", refuse, len(card.charges))
		}
		card.mu.Unlock()
	}
}

// slowCharge has no key: each call takes the money once more. The first one is under way
// until somebody lets it go, and does not hear that it is to stop.
type slowCharge struct {
	t       *testing.T
	entered chan struct{}
	release <-chan struct{}
	taken   atomic.Int32
}

func (*slowCharge) Name() string { return "slow-charge" }

func (c *slowCharge) Run(context.Context, in) (out, error) {
	c.entered <- struct{}{}
	hold(c.t, c.release)
	c.taken.Add(1)
	return out{}, nil
}

// A child charges with no key while its order is reset. Nothing the plan showed has changed,
// so the reset is made; then the charge is saved, the same child starts again and charges a
// second time, and nobody is asked. The plan has to say so first of all, and how to avoid it,
// though every call that the child has saved had a key: nothing shows the one under way.
func TestAPlanSaysThatAChildStillActs(t *testing.T) {
	r := newRig(t)
	release := make(chan struct{})
	card := &slowCharge{t: t, entered: make(chan struct{}, 8), release: release}
	kid := workflow.Define("jd-live", func(ctx workflow.Ctx, v in) (out, error) {
		if _, err := workflow.Do(ctx, "deposit", &keyedCard{charges: map[string]int{}}, v); err != nil {
			return out{}, err
		}
		return workflow.Do(ctx, "card", card, v)
	})
	top := workflow.Define("jd-order3", func(ctx workflow.Ctx, v in) (out, error) { return workflow.Call(ctx, "pay", kid, v) })
	r.worker(r.eng, defs(kid, top))
	h, err := top.Start(r.ctx, r.eng, in{ID: "o1"})
	if err != nil {
		t.Fatal(err)
	}
	recv(t, card.entered, "the charge")
	r.eventually("the order waits for its child", func() bool { return r.status(h.Ref()) == workflow.StatusWaiting })
	req := journal.ResetRequest{From: "pay#0"}
	plan, err := r.eng.PlanReset(r.ctx, h.Ref(), req)
	if err != nil {
		t.Fatal(err)
	}
	req.Seen = plan.Mark
	if err := r.eng.Reset(r.ctx, h.Ref(), req); err != nil {
		t.Fatal(err)
	}
	close(release)
	if _, err := h.Result(r.ctx); err != nil {
		t.Fatalf("setting: the order asks: %v", err)
	}
	if n := card.taken.Load(); n != 2 {
		t.Fatalf("setting: %d charges, want the one under way and one more", n)
	}
	says := strings.Join(plan.Notes[:min(1, len(plan.Notes))], "")
	if plan.StillRunning != 1 || !strings.Contains(says, "child pay#0: its run ") || !strings.Contains(says, "What it does with no key until it has is made again, and nobody is asked: cancel it") {
		t.Errorf("the plan of a child that still charges says %d and first %q", plan.StillRunning, says)
	}
	if plan, err = r.eng.PlanReset(r.ctx, h.Ref(), req); err != nil || plan.StillRunning != 0 || strings.Contains(strings.Join(plan.Notes, "\n"), "may still act") {
		t.Errorf("the child has ended, and a new plan says %d and %q (%v)", plan.StillRunning, plan.Notes, err)
	}
}
