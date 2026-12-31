package engine_test

import (
	"cmp"
	"context"
	"errors"
	"fmt"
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

// A child that fails is resumed by the operator before its parent took the
// end: the child finishes and the parent continues with its result.
func TestChildResume(t *testing.T) {
	r := newRig(t)
	var broken atomic.Bool
	broken.Store(true)
	gate := make(chan struct{})
	// the body has a bug (fixed by the flag) after a saved call: a resume
	// runs the body again over that call.
	child := workflow.Define("cr-child", func(ctx workflow.Ctx, v in) (out, error) {
		o, err := workflow.Run(ctx, "work", func(context.Context) (out, error) { return out{N: 7}, nil })
		if err == nil && broken.Load() {
			hold(t, gate)
			return out{}, workflow.Permanent(errors.New("a bug in the body"))
		}
		return o, err
	})
	parent := workflow.Define("cr-parent", func(ctx workflow.Ctx, v in) (out, error) {
		o, err := workflow.Call(ctx, "child", child, v)
		return out{N: o.N * 2}, err
	})
	r.worker(r.eng, defs(parent, child))
	h, err := parent.Start(r.ctx, r.eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	r.eventually("the parent to wait on its child", func() bool { return r.status(h.Ref()) == journal.RunWaiting })
	if err := r.eng.Pause(r.ctx, backend.PauseTarget{Flow: "cr-parent"}); err != nil {
		t.Fatal(err)
	}
	close(gate)
	var kid workflow.RunRef
	r.eventually("the child to fail", func() bool {
		p, err := r.eng.Query(r.ctx, backend.RunQuery{Flow: "cr-child"})
		if err != nil || len(p.Runs) == 0 {
			return false
		}
		kid = workflow.RunRef{ID: p.Runs[0].ID}
		return p.Runs[0].Status == journal.RunFailed
	})
	broken.Store(false)
	if err := r.eng.Resume(r.ctx, kid); err != nil {
		t.Fatal(err)
	}
	r.eventually("the child done", func() bool { return r.status(kid) == journal.RunDone })
	if err := r.eng.Unpause(r.ctx, backend.PauseTarget{Flow: "cr-parent"}); err != nil {
		t.Fatal(err)
	}
	o, err := h.Result(r.ctx)
	if err != nil || o.N != 14 {
		t.Fatalf("parent: %v %v, want 14", o, err)
	}
	if err := r.eng.Resume(r.ctx, kid); err == nil {
		t.Fatal("a done child was resumed")
	}
}

// A failed child taken by its parent is recovered by a reset of the parent,
// which starts the same child again from its start.
func TestChildRecoveredByParentReset(t *testing.T) {
	r := newRig(t)
	var broken atomic.Bool
	broken.Store(true)
	var starts atomic.Int32
	child := workflow.Define("rr-child", func(ctx workflow.Ctx, v in) (out, error) {
		starts.Add(1)
		return workflow.Run(ctx, "work", func(context.Context) (out, error) {
			if broken.Load() {
				return out{}, errors.New("upstream down")
			}
			return out{N: 3}, nil
		})
	})
	parent := workflow.Define("rr-parent", func(ctx workflow.Ctx, v in) (out, error) {
		return workflow.Call(ctx, "child", child, v)
	})
	r.worker(r.eng, defs(parent, child))
	h, err := parent.Start(r.ctx, r.eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.Result(r.ctx); err == nil {
		t.Fatal("the parent ended done with a failed child")
	}
	broken.Store(false)
	plan, err := r.eng.PlanReset(r.ctx, h.Ref(), journal.ResetRequest{From: journal.FromStart})
	if err != nil {
		t.Fatalf("plan: %v (%+v)", err, plan)
	}
	if err := r.eng.Reset(r.ctx, h.Ref(), journal.ResetRequest{From: journal.FromStart}); err != nil {
		t.Fatal(err)
	}
	o, err := h.Result(r.ctx)
	if err != nil || o.N != 3 {
		t.Fatalf("parent after reset: %v %v", o, err)
	}
	p, err := r.eng.Query(r.ctx, backend.RunQuery{Flow: "rr-child"})
	if err != nil || len(p.Runs) != 1 {
		t.Fatalf("children: %d %v, want the same child started again", len(p.Runs), err)
	}
}

// Cancelling a parent that waits on a Call child cancels the child too.
func TestCancelCascade(t *testing.T) {
	r := newRig(t)
	approve := workflow.NewSignal[string]("approve")
	child := workflow.Define("cc-child", func(ctx workflow.Ctx, v in) (out, error) {
		_, err := workflow.Wait(ctx, "approval", approve)
		return out{}, err
	}, workflow.Accepts(approve))
	parent := workflow.Define("cc-parent", func(ctx workflow.Ctx, v in) (out, error) {
		return workflow.Call(ctx, "child", child, v)
	})
	r.worker(r.eng, defs(parent, child))
	h, err := parent.Start(r.ctx, r.eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	var kid workflow.RunRef
	r.eventually("the child to wait", func() bool {
		p, err := r.eng.Query(r.ctx, backend.RunQuery{Flow: "cc-child"})
		if err != nil || len(p.Runs) == 0 {
			return false
		}
		kid = workflow.RunRef{ID: p.Runs[0].ID}
		return p.Runs[0].Status == journal.RunWaiting && r.status(h.Ref()) == journal.RunWaiting
	})
	if err := h.Cancel(r.ctx); err != nil {
		t.Fatal(err)
	}
	r.eventually("both cancelled", func() bool {
		return r.status(h.Ref()) == journal.RunCancelled && r.status(kid) == journal.RunCancelled
	})
}

// A Call with a Timeout gives up on a child that does not end in time: the
// parent gets ErrTimeout and the child is asked to cancel.
func TestCallTimeout(t *testing.T) {
	r := newRig(t)
	approve := workflow.NewSignal[string]("approve")
	child := workflow.Define("ct-child", func(ctx workflow.Ctx, v in) (out, error) {
		_, err := workflow.Wait(ctx, "approval", approve)
		return out{}, err
	}, workflow.Accepts(approve))
	parent := workflow.Define("ct-parent", func(ctx workflow.Ctx, v in) (out, error) {
		_, err := workflow.Call(ctx, "child", child, v, workflow.Timeout(200*time.Millisecond))
		if !errors.Is(err, workflow.ErrTimeout) {
			return out{}, err
		}
		_, err = workflow.Wait(ctx, "after", approve)
		return out{N: -1}, err
	}, workflow.Accepts(approve))
	r.worker(r.eng, defs(parent, child))
	h, err := parent.Start(r.ctx, r.eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	r.eventually("the parent waits after the timeout", func() bool { return r.status(h.Ref()) == journal.RunWaiting && r.childCount("ct-child") == 1 })
	p, err := r.eng.Query(r.ctx, backend.RunQuery{Flow: "ct-child"})
	if err != nil {
		t.Fatal(err)
	}
	// the timeout itself stops the child, not the parent's end
	r.eventually("the child cancelled", func() bool { return r.status(workflow.RunRef{ID: p.Runs[0].ID}) == journal.RunCancelled })
	if s := r.status(h.Ref()); s.Stopped() {
		t.Fatalf("parent %v, want it still live", s)
	}
	if err := workflow.Send(r.ctx, r.eng, h.Ref(), approve, "go"); err != nil {
		t.Fatal(err)
	}
	o, err := h.Result(r.ctx)
	if err != nil || o.N != -1 {
		t.Fatalf("parent: %v %v, want the timeout branch", o, err)
	}
}

// childCount is the number of runs of flow.
func (r *rig) childCount(flow string) int {
	p, err := r.eng.Query(r.ctx, backend.RunQuery{Flow: flow})
	if err != nil {
		r.t.Fatal(err)
	}
	return len(p.Runs)
}

// cutEnds is a backend whose settles fail with err while cut is set. From the first
// of them on until cut is taken back it reads that many runs, and then no more
// before the caller gives up.
type cutEnds struct {
	*Backend
	cut, failed atomic.Bool
	err         error
	reads       atomic.Int64 // left
}

func (b *cutEnds) Get(ctx context.Context, ref workflow.RunRef) (backend.RunRow, error) {
	if b.cut.Load() && b.failed.Load() && b.reads.Add(-1) < 0 {
		<-ctx.Done()
		return backend.RunRow{}, ctx.Err()
	}
	return b.Backend.Get(ctx, ref)
}

func (b *cutEnds) Settle(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error) {
	if b.cut.Load() {
		b.failed.Store(true)
		return nil, b.err
	}
	return b.Backend.Settle(ctx, l, s)
}

// The end of a run is cut off by the lease. Its log names the children it left
// only when enough of them are at work: a link stays when its child has ended,
// and nobody should be sent to cancel those, or children that are not its own to
// stop.
func TestTheLogNamesOnlyChildrenAtWork(t *testing.T) {
	late := context.DeadlineExceeded
	for name, c := range map[string]struct {
		ended, left int
		err         error
		opt         workflow.SpawnOption
		lease       time.Duration // 0: ten minutes. The engine looks at the children for a tenth of it
		reads       int64         // how many runs the store reads in that time
		line        string        // what it says of the children at work; "": no line
	}{
		"all at work":         {left: 150, reads: 150, err: late, line: "100 or more"},
		"many ended before":   {ended: 1500, left: 120, reads: 150, err: late, line: "100 or more"},
		"too slow to count":   {left: 150, reads: 20, err: late, lease: 35 * time.Second, line: "not counted in time"},
		"all ended":           {ended: 150, reads: 150, err: late},
		"few left":            {ended: 60, left: 90, reads: 150, err: late},
		"detached":            {left: 150, err: late, opt: workflow.Detach()},
		"another store error": {left: 150, err: errors.New("the disk is full")},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := newFakeRig(t)
			lease := cmp.Or(c.lease, 10*time.Minute)
			be := &cutEnds{Backend: r.be, err: c.err}
			be.reads.Store(c.reads)
			eng := engine.New(be, engine.Clock(r.fk), engine.Poll(time.Hour), logTo(r.log), engine.Lease(lease))
			quick := workflow.Define("quick", func(_ workflow.Ctx, i int) (int, error) { return i, nil })
			stay := workflow.Define("stay", func(_ workflow.Ctx, i int) (int, error) { return i, nil }) // no worker has it
			parent := workflow.Define("fan", func(ctx workflow.Ctx, _ int) (int, error) {
				if c.ended > 0 {
					g, err := workflow.Spawn(ctx, "quick", quick, make([]int, c.ended), workflow.CountsOnly())
					if err != nil {
						return 0, err
					}
					if _, err := workflow.Wait(ctx, "all", g.Done()); err != nil {
						return 0, err
					}
				}
				if c.left > 0 {
					opts := []workflow.SpawnOption{workflow.CountsOnly()}
					if c.opt != nil {
						opts = append(opts, c.opt)
					}
					if _, err := workflow.Spawn(ctx, "stay", stay, make([]int, c.left), opts...); err != nil {
						return 0, err
					}
				}
				return workflow.Run(ctx, "last", func(context.Context) (int, error) { be.cut.Store(true); return 7, nil })
			})
			r.worker(eng, []workflow.Definition{parent, quick}, engine.Slots(8))
			h, err := parent.Start(r.ctx, eng, 0)
			if err != nil {
				t.Fatal(err)
			}
			// the one worker's poll, and the wait before the settle's second try
			r.eventually("the first settle to fail", func() bool { return be.failed.Load() && r.fk.Pending() == 2 })
			r.fk.Advance(lease - time.Second) // no time for a second try, and nobody else's run yet
			r.idle(eng)                       // the pass is over, and its look at the children with it
			if !strings.Contains(r.log.String(), `"msg":"settle failed"`) {
				t.Fatalf("no settle was cut off; log:\n%s", r.log)
			}
			said := strings.Contains(r.log.String(), "the run may not be able to end")
			if said != (c.line != "") {
				t.Errorf("the line was there: %v, want %q; log:\n%s", said, c.line, r.log)
			}
			if said && !strings.Contains(r.log.String(), `"at_work":"`+c.line+`","child_flows":["stay"]`) {
				t.Errorf("the line does not name the children at work; log:\n%s", r.log)
			}
			be.cut.Store(false)
			r.fk.Advance(time.Second) // the store lets the run go
			eng.Wake()
			if got, err := h.Result(r.ctx); err != nil || got != 7 {
				t.Fatalf("the parent answered %d, %v", got, err)
			}
		})
	}
}

// The cart changed, and below the payment of the old one a capture still waits
// for its signal. It has done nothing yet and will: the plan and the pages of the
// order and of its new payment name it, also when it is an item of a Spawn that
// the new list does not have.
func TestARunLeftGoingIsTold(t *testing.T) {
	for _, spawn := range []bool{false, true} {
		t.Run(fmt.Sprint("spawn ", spawn), func(t *testing.T) {
			r := newFakeRig(t)
			cart, fails, charges := "A", true, 0
			sig := workflow.NewSignal[in]("shipped")
			capture := workflow.Define("left-capture", func(ctx workflow.Ctx, v in) (out, error) {
				if _, err := workflow.Wait(ctx, "shipped", sig); err != nil {
					return out{}, err
				}
				return workflow.Do(ctx, "card", keyedFn{"card", func(context.Context, in) (out, error) { charges++; return out{}, nil }}, v)
			}, workflow.Accepts(sig))
			pay := workflow.Define("left-pay", func(ctx workflow.Ctx, v in) (out, error) {
				_, err := workflow.Spawn(ctx, "capture", capture, []in{v}, workflow.Detach())
				return out{}, err
			})
			order := workflow.Define("left-order", func(ctx workflow.Ctx, v in) (out, error) {
				id, err := workflow.Run(ctx, "cart", func(context.Context) (string, error) { return cart, nil }, workflow.ReadOnly())
				if err != nil {
					return out{}, err
				}
				if spawn {
					g, err := workflow.Spawn(ctx, "pay", pay, []in{{ID: id}})
					if err != nil {
						return out{}, err
					}
					if _, err := workflow.Wait(ctx, "paid", g.Done()); err != nil {
						return out{}, err
					}
				} else if _, err := workflow.Call(ctx, "pay", pay, in{ID: id}); err != nil {
					return out{}, err
				}
				return out{}, ro(ctx, "courier", func() error {
					if fails {
						return errC
					}
					return nil
				})
			})
			r.worker(r.eng, defs(capture, pay, order))
			h, err := order.Start(r.ctx, r.eng, in{ID: "o"})
			if err != nil {
				t.Fatal(err)
			}
			r.idle(r.eng)
			left := r.runsOf("left-capture")
			if len(left) != 1 || left[0].Status != journal.RunWaiting {
				t.Fatalf("the capture does not wait: %+v", left)
			}
			cart, fails = "B", false
			req := journal.ResetRequest{From: "cart#0"}
			plan, err := r.eng.PlanReset(r.ctx, h.Ref(), req)
			if err != nil {
				t.Fatal(err)
			}
			if err := r.eng.Reset(r.ctx, h.Ref(), req); err != nil {
				t.Fatal(err)
			}
			if _, err := h.Result(r.ctx); err != nil {
				t.Fatal(err)
			}
			says := fmt.Sprintf("has not ended, and may still act (run %s)", left[0].ID)
			if notes := strings.Join(plan.Notes, "\n"); !strings.Contains(notes, says) {
				t.Errorf("the plan does not name the capture: %q", notes)
			}
			told := map[string]int{}
			for _, x := range append(r.runsOf("left-pay"), r.runsOf("left-order")...) {
				v, err := history.Read(r.ctx, r.eng.Backend(), workflow.RunRef{ID: x.ID})
				if err != nil {
					t.Fatal(err)
				}
				for _, e := range v.Page {
					told[v.Flow] += strings.Count(string(e.Output), says)
				}
			}
			want := 1
			if spawn { // an item's own page is about that item
				want = 0
			}
			if told["left-order"] != 1 || told["left-pay"] != want {
				t.Errorf("the pages name the capture %v", told)
			}
			if charges != 0 {
				t.Errorf("%d charges before a signal", charges)
			}
		})
	}
}
