package engine_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/history"
	"github.com/ubgo/workflow/engine/versions"
	"github.com/ubgo/workflow/journal"
)

// A child refused once stays refused for that call, though the pass asks again
// (another child was still stopping) and the interceptor would now say yes.
func TestRefusalIsFinal(t *testing.T) {
	var after atomic.Bool
	var refusals toldCount
	icp := func(ctx context.Context, q workflow.StartRequest, next startNext) (workflow.RunRef, error) {
		if q.Flow == "rr-kid" && strings.Contains(string(q.Input), `"b"`) && after.Load() && refusals.Add(1) == 1 {
			return workflow.RunRef{}, errBlocked
		}
		return next(ctx, q)
	}
	r := newRig(t, engine.InterceptStart(icp), engine.Lease(5*time.Second))
	entered, release := make(chan struct{}, 9), make(chan struct{})
	var aTries, bAfter atomic.Int32
	var took toldCount
	kid := workflow.Define("rr-kid", func(ctx workflow.Ctx, v in) (out, error) {
		return workflow.Run(ctx, "work", func(ctx context.Context) (out, error) {
			if v.ID == "a" && aTries.Add(1) == 1 {
				entered <- struct{}{}
				hold(t, release)
			}
			if v.ID == "b" && after.Load() {
				bAfter.Add(1)
			}
			return out{N: 1}, nil
		})
	})
	var mu sync.Mutex
	var got []string
	par := workflow.Define("rr-par", func(ctx workflow.Ctx, v in) (int, error) {
		g, err := workflow.Spawn(ctx, "s", kid, []in{{ID: "a"}, {ID: "b"}}, workflow.ReportEach())
		if err != nil {
			return 0, err
		}
		var l []string
		for i := 0; i < 3; i++ {
			e, err := workflow.Wait(ctx, "e", g.Ended(), workflow.Timeout([]time.Duration{10 * time.Second, 10 * time.Second, 200 * time.Millisecond}[i])) // the third never comes
			if err != nil {
				l = append(l, "timeout")
				break
			}
			took.Add(1)
			l = append(l, string(rune('a'+e.Index))+":"+string(e.Status)+":"+e.Err)
		}
		mu.Lock()
		got = l
		mu.Unlock()
		return len(l), nil
	})
	r.worker(r.eng, defs(kid, par))
	h, err := par.Start(r.ctx, r.eng, in{ID: "p"})
	if err != nil {
		t.Fatal(err)
	}
	recv(t, entered, "the step")
	r.eventually("parked", func() bool { return r.status(h.Ref()) == journal.RunWaiting })
	// b is done, and the parent took its end and parked again: b still running
	// would be asked for again, and may then start; the parent still running
	// would refuse the reset (ErrLeaseLost)
	r.eventually("b's end taken", func() bool {
		row, err := r.eng.Get(r.ctx, h.Ref())
		if err != nil {
			t.Fatal(err)
		}
		// no pass is due: it waits out its ten seconds for a's end
		return took.Load() > 0 && row.Status == journal.RunWaiting && time.Until(row.DueAt) > time.Second
	})
	after.Store(true)
	if err := r.eng.Reset(r.ctx, h.Ref(), journal.ResetRequest{From: "s#0"}); err != nil {
		t.Fatal(err)
	}
	// the pass that was refused is over: it waits for a's end
	r.eventually("refused", func() bool { return refusals.Load() >= 1 && r.status(h.Ref()) == journal.RunWaiting })
	close(release)
	if _, err := h.Result(r.ctx); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	t.Logf("ends the parent took: %v; b worked %d times after it was refused", got, bAfter.Load())
	n := 0
	for _, e := range got {
		if strings.HasPrefix(e, "b:") {
			if n++; !strings.Contains(e, errBlocked.Error()) {
				t.Errorf("the parent took %q, want the refusal", e)
			}
		}
	}
	if n != 1 || bAfter.Load() != 0 {
		t.Errorf("child b ended %d times for one Spawn, and ran %d times after its final no", n, bAfter.Load())
	}
}

// When the start of one child is refused, a child that ended done before keeps its
// result.
func TestRefusalKeepsDoneChildren(t *testing.T) {
	var refuse atomic.Bool
	icp := func(ctx context.Context, q workflow.StartRequest, next startNext) (workflow.RunRef, error) {
		if q.Flow == "rr-kid2" && refuse.Load() {
			return workflow.RunRef{}, errBlocked
		}
		return next(ctx, q)
	}
	r := newRig(t, engine.InterceptStart(icp))
	kid := workflow.Define("rr-kid2", func(ctx workflow.Ctx, v in) (out, error) { return out{N: 1}, nil })
	par := workflow.Define("rr-par2", func(ctx workflow.Ctx, v in) (tally, error) { return startWays["spawn"](ctx, kid) })
	r.worker(r.eng, defs(kid, par))
	h, err := par.Start(r.ctx, r.eng, in{ID: "p"})
	if err != nil {
		t.Fatal(err)
	}
	if g, err := h.Result(r.ctx); err != nil || g.N != 2 {
		t.Fatal(g, err)
	}
	refuse.Store(true)
	if err := r.eng.Reset(r.ctx, h.Ref(), journal.ResetRequest{From: "s#0", KeepDone: true}); err != nil {
		t.Fatal(err)
	}
	g, err := h.Result(r.ctx)
	if err != nil || g.N != 2 {
		t.Errorf("KeepDone: %+v, %v; want the 2 kept done children", g, err)
	}
}

// A detached child of an ended generation still runs when its parent spawns it
// again: it is asked to stop, so the parent never waits for ever.
func TestStoppingChildIsAskedToStop(t *testing.T) {
	for _, mode := range []string{"fails", "parks"} {
		t.Run(mode, func(t *testing.T) {
			r := newRig(t)
			entered, release := make(chan struct{}, 9), make(chan struct{})
			var tries atomic.Int32
			sig := workflow.NewSignal[string]("never")
			c := workflow.Define("rr-c", func(ctx workflow.Ctx, v in) (out, error) {
				o, err := workflow.Run(ctx, "work", func(ctx context.Context) (out, error) {
					if tries.Add(1) > 1 {
						return out{N: 2}, nil
					}
					entered <- struct{}{}
					hold(t, release)
					if mode == "fails" {
						return out{}, workflow.Permanent(errors.New("boom"))
					}
					return out{N: 1}, nil
				})
				if err != nil || o.N == 2 {
					return o, err
				}
				_, err = workflow.Wait(ctx, "w", sig)
				return out{}, err
			}, workflow.Accepts(sig))
			var p workflow.Flow[int, int]
			p = workflow.Define("rr-p", func(ctx workflow.Ctx, v int) (int, error) {
				if v == 0 {
					if _, err := workflow.Spawn(ctx, "s", c, []in{{ID: "x"}}, workflow.Detach()); err != nil {
						return 0, err
					}
					return 0, p.ContinueAsNew(ctx, 1)
				}
				return v, nil
			})
			g := workflow.Define("rr-g", func(ctx workflow.Ctx, v in) (int, error) { return workflow.Call(ctx, "p", p, 0) })
			r.worker(r.eng, defs(c, p, g))
			h, err := g.Start(r.ctx, r.eng, in{ID: "g"})
			if err != nil {
				t.Fatal(err)
			}
			recv(t, entered, "the step")
			if _, err := h.Result(r.ctx); err != nil {
				t.Fatal(err)
			}
			if err := r.eng.Reset(r.ctx, h.Ref(), journal.ResetRequest{From: "p#0"}); err != nil {
				t.Fatal(err)
			}
			r.eventually("p parks", func() bool { return r.runsOf("rr-p")[0].Status == journal.RunWaiting })
			if !r.runsOf("rr-c")[0].CancelAsked {
				t.Error("p waits for the child of before, and nobody asked that one to stop")
			}
			close(release)
			ctx, cancel := context.WithTimeout(r.ctx, 3*time.Second)
			defer cancel()
			if _, err := h.Result(ctx); err != nil {
				pr, cr := r.runsOf("rr-p")[0], r.runsOf("rr-c")[0]
				t.Errorf("the parent waits for ever: %v; p %s waits %+v due %v; c %s attempt %d", err, pr.Status, pr.Waits, pr.DueAt, cr.Status, cr.Attempt)
			}
		})
	}
}

// A refund that may have happened is not forgotten because asking for it again
// was refused: the reset over the charge still needs a person.
func TestRefusedRefundIsNotForgotten(t *testing.T) {
	var refuse atomic.Bool
	icp := func(ctx context.Context, q workflow.StartRequest, next startNext) (workflow.RunRef, error) {
		if q.Flow == "rr-refund" && refuse.Load() {
			return workflow.RunRef{}, errBlocked
		}
		return next(ctx, q)
	}
	r := newRig(t, engine.InterceptStart(icp))
	refund := workflow.Define("rr-refund", func(ctx workflow.Ctx, v in) (out, error) {
		return workflow.Do(ctx, "refund", keyedFn{"refund", func(context.Context, in) (out, error) { return out{}, errors.New("reply lost") }}, v, workflow.Retry(workflow.RetryPolicy{Attempts: 1}))
	})
	par := workflow.Define("rr-order", func(ctx workflow.Ctx, v in) (out, error) {
		if _, err := workflow.Run(ctx, "charge", func(context.Context) (out, error) { return out{N: 1}, nil }); err != nil {
			return out{}, err
		}
		ref, _ := workflow.LastCall(ctx)
		if _, err := workflow.Call(workflow.Compensating(ctx, ref), "back", refund, in{ID: "x"}); err != nil {
			return out{}, err
		}
		return out{}, errors.New("order given up")
	})
	r.worker(r.eng, defs(refund, par))
	h, err := par.Start(r.ctx, r.eng, in{ID: "p"})
	if err != nil {
		t.Fatal(err)
	}
	_, _ = h.Result(r.ctx)
	look := func(when string) (definite bool) {
		s, err := r.be.Snapshot(r.ctx, h.Ref().ID)
		if err != nil {
			t.Fatal(err)
		}
		for _, rec := range s.Records {
			if rec.Key == "back#0" {
				definite = rec.Definite
				t.Logf("%s: back#0 %s definite=%v err=%v", when, rec.Status, rec.Definite, rec.Err.Msg)
			}
		}
		_, err = r.eng.PlanReset(r.ctx, h.Ref(), journal.ResetRequest{From: journal.FromStart})
		if !errors.As(err, new(*journal.ForwardError)) {
			t.Errorf("%s: a reset over the charge asks nobody: %v", when, err)
		}
		return definite
	}
	look("attempt 1")
	refuse.Store(true)
	if err := r.eng.Reset(r.ctx, h.Ref(), journal.ResetRequest{From: "back#0"}); err != nil {
		t.Fatal(err)
	}
	_, _ = h.Result(r.ctx)
	if look("attempt 2, refused") {
		t.Errorf("a refund that may have happened is a definite no")
	}
	v, _ := history.Read(r.ctx, r.eng.Backend(), h.Ref())
	t.Logf("children %+v, declines %v", v.Children, v.Declines)
	if err := r.eng.Reset(r.ctx, h.Ref(), journal.ResetRequest{From: "back#0"}); err != nil {
		t.Fatal(err)
	}
	_, _ = h.Result(r.ctx)
	s, _ := r.be.Snapshot(r.ctx, h.Ref().ID)
	for _, rec := range s.Records {
		t.Logf("attempt 3: %s %s", rec.Key, rec.Status)
	}
}

// A parent is not told its child was refused while the old attempt still works.
func TestRefusedWhileTheOldAttemptRuns(t *testing.T) {
	var refuse atomic.Bool
	icp := func(ctx context.Context, q workflow.StartRequest, next startNext) (workflow.RunRef, error) {
		if q.Flow == "rr-k3" && refuse.Load() {
			return workflow.RunRef{}, errBlocked
		}
		return next(ctx, q)
	}
	r := newRig(t, engine.InterceptStart(icp))
	entered, release := make(chan struct{}, 2), make(chan struct{})
	kid := workflow.Define("rr-k3", func(ctx workflow.Ctx, v in) (out, error) {
		return workflow.Run(ctx, "w", func(context.Context) (out, error) { entered <- struct{}{}; hold(t, release); return out{N: 1}, nil })
	})
	par := workflow.Define("rr-p3", func(ctx workflow.Ctx, v in) (string, error) {
		_, err := workflow.Call(ctx, "k", kid, v)
		if err != nil {
			return "failed: " + err.Error(), nil
		}
		return "ok", nil
	})
	r.worker(r.eng, defs(kid, par))
	h, _ := par.Start(r.ctx, r.eng, in{ID: "p"})
	recv(t, entered, "the step")
	r.eventually("parked", func() bool { return r.status(h.Ref()) == journal.RunWaiting })
	refuse.Store(true)
	if err := r.eng.Reset(r.ctx, h.Ref(), journal.ResetRequest{From: "k#0"}); err != nil {
		t.Fatal(err)
	}
	r.eventually("the child asked to stop", func() bool { return r.runsOf("rr-k3")[0].CancelAsked })
	// the reset made the parent due: its pass, which would tell it too soon, is over
	r.eventually("the parent's pass", func() bool { s := r.status(h.Ref()); return s == journal.RunWaiting || s.Stopped() })
	if s := r.status(h.Ref()); s.Stopped() {
		t.Errorf("the parent is %s while its child still works", s)
	}
	close(release)
	got, err := h.Result(r.ctx)
	if st := r.runsOf("rr-k3")[0].Status; err != nil || !strings.Contains(got, errBlocked.Error()) || !st.Ended() {
		t.Errorf("%q, %v; the child is %s; want the refusal, told after the child ended", got, err, st)
	}
}

// Reading a flow's versions before its first worker leaves the mode to it.
func TestManualVersionsAfterARead(t *testing.T) {
	r := newRig(t)
	if _, err := versions.Read(r.ctx, r.eng.Backend(), "rr-mv"); err != nil {
		t.Fatal(err)
	}
	_ = versions.SetCurrent(r.ctx, r.eng, "rr-mv", 7, "alice") // refused: no worker
	fl := workflow.Define("rr-mv", func(ctx workflow.Ctx, v in) (out, error) { return out{}, nil })
	r.worker(r.eng, defs(fl), engine.ManualVersions())
	r.idle(r.eng)
	v, err := versions.Read(r.ctx, r.eng.Backend(), "rr-mv")
	if err != nil || v.Mode != "set" {
		t.Errorf("mode %q, %v; want set: only the worker created the row", v.Mode, err)
	}
}

// A declaration with no revision takes over a schedule an operator made.
func TestCodeTakesAnOperatorsSchedule(t *testing.T) {
	r := newFakeRig(t)
	fl := workflow.Define("rr-sf", func(ctx workflow.Ctx, v in) (out, error) { return out{}, nil })
	if err := r.eng.PutSchedule(r.ctx, workflow.Schedule(fl, "nightly", cron.Spec{Expr: "0 5 * * *"}, in{})); err != nil {
		t.Fatal(err)
	}
	w := r.eng.Worker()
	if err := w.Register(fl); err != nil {
		t.Fatal(err)
	}
	if err := w.Schedule(workflow.Schedule(fl, "nightly", cron.Spec{Expr: "0 2 * * *"}, in{})); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(r.ctx, 300*time.Millisecond)
	defer cancel()
	if err := w.Start(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("the worker did not start: %v", err)
	}
	rows, err := r.eng.Schedules(r.ctx)
	if err != nil || len(rows) != 1 || rows[0].Def.Spec.Expr != "0 2 * * *" {
		t.Errorf("the schedules are %+v, %v; want the one of the code", rows, err)
	}
}

// A version a live worker runs through UpgradeFrom may be made current.
func TestSetCurrentToAnUpgradedVersion(t *testing.T) {
	r := newRig(t)
	v2 := workflow.Define("rr-up", func(ctx workflow.Ctx, v in) (out, error) { return out{}, nil }, workflow.Version(2), workflow.UpgradeFrom(1))
	r.worker(r.eng, defs(v2))
	r.idle(r.eng)
	if err := versions.SetCurrent(r.ctx, r.eng, "rr-up", 1, "alice"); err != nil {
		t.Errorf("version 1, which the live worker runs through UpgradeFrom: %v", err)
	}
}

// No version below 1 is made current or ramped to.
func TestVersionZeroIsRefused(t *testing.T) {
	r := newRig(t)
	fl := workflow.Define("rr-z", func(ctx workflow.Ctx, v in) (out, error) { return out{}, nil })
	r.worker(r.eng, defs(fl))
	r.idle(r.eng)
	err := versions.SetCurrent(r.ctx, r.eng, "rr-z", 0, "alice")
	v, _ := versions.Read(r.ctx, r.eng.Backend(), "rr-z")
	if err == nil {
		t.Errorf("version 0, which nobody serves, was set: %+v", v)
	}
	if err := versions.Ramp(r.ctx, r.eng, "rr-z", 0, 50, "alice"); err == nil {
		t.Errorf("a ramp of 50%% to version 0 was set")
	}
}

// A key whose older done run an operator held reads the later run again once
// the operator gave it back.
func TestKeyAfterAnOperatorGaveBack(t *testing.T) {
	r := newFakeRig(t)
	mk := func() journal.RunID {
		nr := backend.NewRun{ID: journal.NewRunID(), Flow: "f", Key: "k", Instance: journal.NewInstanceID(), Version: 1, Input: []byte(`{}`), InputFP: "sha256:x", Codec: "json", KeyHash: "sha256"}
		if _, err := r.be.Create(r.ctx, nr); err != nil {
			t.Fatal(err)
		}
		cs, _, err := r.be.Claim(r.ctx, backend.ClaimRequest{Node: "n", Max: 1, Lease: time.Minute, Flows: map[string]backend.ServedFlow{"f": {Versions: []backend.ServedVersion{{Version: 1}}}}})
		if err != nil || len(cs) != 1 {
			t.Fatal(cs, err)
		}
		if _, err := r.be.Settle(r.ctx, cs[0].Lease, journal.Settlement{Run: nr.ID, Status: journal.RunDone, Output: []byte(`1`)}); err != nil {
			t.Fatal(err)
		}
		return nr.ID
	}
	old, later := mk(), mk()
	l, err := r.be.AcquireForOperator(r.ctx, old)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.be.Settle(r.ctx, l, journal.Settlement{Run: old, Abandon: true}); err != nil {
		t.Fatal(err)
	}
	row, err := r.be.Get(r.ctx, workflow.RunRef{Flow: "f", Key: "k"})
	if err != nil || row.ID != later {
		t.Errorf("after a refused reset of the older run the key reads the older run (%v)", err)
	}
}

// A give-back that ends a run asked to cancel is told as the end of its pass.
func TestCancelledByAGiveBackIsThePassEnd(t *testing.T) {
	var ns notices
	var eng *engine.Engine
	var once atomic.Bool
	r := newRig(t, engine.Observe(ns.observe), engine.Observe(func(o journal.Observed) {
		if o.Status == journal.RunRunning && once.CompareAndSwap(false, true) {
			_ = eng.Cancel(context.Background(), workflow.RunRef{ID: o.Run})
			panic("observer bug")
		}
	}))
	eng = r.eng
	fl := workflow.Define("rr-ob", func(ctx workflow.Ctx, v in) (out, error) { return out{}, errors.New("x") })
	r.worker(r.eng, defs(fl))
	h, _ := fl.Start(r.ctx, r.eng, in{ID: "x"})
	r.eventually("cancelled", func() bool { return r.status(h.Ref()) == journal.RunCancelled })
	r.idle(r.eng)
	ns.mu.Lock()
	defer ns.mu.Unlock()
	var cancelled []journal.Observed
	for _, o := range ns.got {
		if o.Status == journal.RunCancelled {
			cancelled = append(cancelled, o)
		}
	}
	if len(cancelled) != 1 || cancelled[0].Pass == "" || cancelled[0].Left != journal.PassSettled {
		t.Errorf("cancelled notices %+v, want one: the pass's own end", cancelled)
	}
}
