package engine_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// gauge counts the bodies inside a section at once and the most seen.
type gauge struct {
	mu        sync.Mutex
	now, most int
}

func (g *gauge) in() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.now++
	g.most = max(g.most, g.now)
}

func (g *gauge) out() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.now--
}

func (g *gauge) max() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.most
}

// sit stays in the gauge until another comes in beside it, or the worker looked
// for one three times: then none that is due may come.
func (g *gauge) sit(ctx context.Context, b *looks) {
	g.in()
	defer g.out()
	from := b.of("n")
	within(waitMax, func() bool { return g.max() > 1 || b.of("n") >= from+3 || ctx.Err() != nil })
}

// busy is a flow whose one call sits in the gauge.
func busy(name string, g *gauge, b *looks) workflow.Flow[in, out] {
	return workflow.Define(name, func(ctx workflow.Ctx, v in) (out, error) {
		return workflow.Run(ctx, "work", func(ctx context.Context) (out, error) {
			g.sit(ctx, b)
			return out{N: 1}, nil
		})
	})
}

func startAll(r *rig, fl workflow.Flow[in, out], ids ...string) []workflow.Handle[out] {
	r.t.Helper()
	var hs []workflow.Handle[out]
	for _, id := range ids {
		h, err := fl.Start(r.ctx, r.eng, in{ID: id})
		if err != nil {
			r.t.Fatal(err)
		}
		hs = append(hs, h)
	}
	return hs
}

func allDone(r *rig, hs []workflow.Handle[out]) {
	r.t.Helper()
	for _, h := range hs {
		if _, err := h.Result(r.ctx); err != nil {
			r.t.Fatal(err)
		}
	}
}

// A LimitBy cap of 1 runs the runs of one key one at a time.
func TestLimitOneAtATime(t *testing.T) {
	r, b := newLooksRig(t)
	g := &gauge{}
	fl := busy("lim-one", g, b).LimitBy(1, func(in) string { return "lim-one:k" })
	hs := startAll(r, fl, "a", "b", "c", "d", "e") // before the worker: all are due when the first one works
	r.worker(r.eng, defs(fl))
	allDone(r, hs)
	if g.max() != 1 {
		t.Fatalf("%d ran at once under a limit of 1", g.max())
	}
}

// A start that finds a SkipWhenFull limit full makes no run.
func TestSkipWhenFull(t *testing.T) {
	r := newRig(t)
	approve := workflow.NewSignal[string]("approve")
	fl := workflow.Define("lim-skip", func(ctx workflow.Ctx, v in) (out, error) {
		_, err := workflow.Wait(ctx, "ok", approve)
		return out{}, err
	}, workflow.Accepts(approve)).LimitBy(1, func(in) string { return "lim-skip:k" }, workflow.SkipWhenFull())
	r.worker(r.eng, defs(fl))
	h := startAll(r, fl, "a")[0]
	if _, err := fl.Start(r.ctx, r.eng, in{ID: "b"}); !errors.Is(err, workflow.ErrSkipped) {
		t.Fatalf("second start: %v, want ErrSkipped", err)
	}
	if err := workflow.Send(r.ctx, r.eng, h.Ref(), approve, "yes"); err != nil {
		t.Fatal(err)
	}
	allDone(r, []workflow.Handle[out]{h})
	if _, err := fl.Start(r.ctx, r.eng, in{ID: "c"}); err != nil {
		t.Fatalf("start after the holder ended: %v", err)
	}
}

// SetLimit MaxRuns(0) stops a key; NoLimit frees it.
func TestSetLimitStopsAndFrees(t *testing.T) {
	r, b := newLooksRig(t)
	g := &gauge{}
	fl := busy("lim-set", g, b).LimitBy(1, func(in) string { return "lim-set:k" })
	r.worker(r.eng, defs(fl))
	if err := r.eng.SetLimit(r.ctx, "lim-set:k", backend.MaxRuns(0)); err != nil {
		t.Fatal(err)
	}
	hs := startAll(r, fl, "a", "b", "c")
	r.idle(r.eng)
	if !b.more(r.ctx, 5, "n") {
		t.Fatal("the worker looks no more")
	}
	for _, h := range hs {
		if s := r.status(h.Ref()); s != journal.RunQueued {
			t.Fatalf("a run under MaxRuns(0) is %s", s)
		}
	}
	if err := r.eng.SetLimit(r.ctx, "lim-set:k", backend.NoLimit); err != nil {
		t.Fatal(err)
	}
	allDone(r, hs)
	if g.max() < 2 {
		t.Fatalf("NoLimit ran %d at once, want them together", g.max())
	}
	if err := r.eng.SetLimit(r.ctx, "lim-set:k", backend.MaxRuns(-1)); !errors.Is(err, workflow.ErrMisuse) {
		t.Fatalf("MaxRuns(-1): %v", err)
	}
}

// MaxOf answers per key at admission: NoLimit admits every run, MaxRuns(0) none,
// and an error keeps the LimitBy maximum on a key's first admission.
func TestMaxOf(t *testing.T) {
	r, b := newLooksRig(t)
	gs := map[string]*gauge{"free": {}, "pro": {}, "err": {}}
	fl := workflow.Define("lim-maxof", func(ctx workflow.Ctx, v in) (out, error) {
		return workflow.Run(ctx, "work", func(ctx context.Context) (out, error) {
			gs[v.ID[:len(v.ID)-1]].sit(ctx, b)
			return out{}, nil
		})
	}).LimitBy(1, func(v in) string { return "plan:" + v.ID[:len(v.ID)-1] })
	var asked atomic.Int32
	answer := func(_ context.Context, key string) (backend.Limit, error) {
		asked.Add(1)
		switch key {
		case "plan:free":
			return backend.MaxRuns(0), nil
		case "plan:pro":
			return backend.NoLimit, nil
		}
		return backend.Limit{}, errors.New("settings table down")
	}
	free := startAll(r, fl, "free1") // all before the worker: they are due together
	pro := startAll(r, fl, "pro1", "pro2", "pro3")
	bad := startAll(r, fl, "err1", "err2", "err3")
	r.worker(r.eng, defs(fl), engine.MaxOf("plan:", answer))
	allDone(r, pro)
	allDone(r, bad)
	if gs["pro"].max() < 2 {
		t.Fatalf("NoLimit ran %d at once", gs["pro"].max())
	}
	if gs["err"].max() != 1 {
		t.Fatalf("an erring MaxOf ran %d at once, want the LimitBy maximum 1", gs["err"].max())
	}
	if s := r.status(free[0].Ref()); s != journal.RunQueued {
		t.Fatalf("a run under MaxRuns(0) is %s", s)
	}
	if asked.Load() == 0 {
		t.Fatal("MaxOf was never asked")
	}
}

// waiter waits for a signal when its input says so, and ends at once
// otherwise; under a limit of 1 on one key.
func waiter(name string, approve workflow.Signal[string], opts ...workflow.LimitOption) workflow.Flow[in, out] {
	return workflow.Define(name, func(ctx workflow.Ctx, v in) (out, error) {
		if v.ID == "waits" {
			if _, err := workflow.Wait(ctx, "ok", approve); err != nil {
				return out{}, err
			}
		}
		return out{N: 1}, nil
	}, workflow.Accepts(approve)).LimitBy(1, func(in) string { return name + ":k" }, opts...)
}

// ReleaseWhileWaiting gives the slot back while the run waits; by default a
// waiting run keeps it.
func TestReleaseWhileWaiting(t *testing.T) {
	for _, tc := range []struct {
		name    string
		release bool
	}{{"release", true}, {"hold", false}} {
		t.Run(tc.name, func(t *testing.T) {
			r, looked := newLooksRig(t)
			approve := workflow.NewSignal[string]("approve")
			var opts []workflow.LimitOption
			if tc.release {
				opts = append(opts, workflow.ReleaseWhileWaiting())
			}
			fl := waiter("lim-rww-"+tc.name, approve, opts...)
			r.worker(r.eng, defs(fl))
			a := startAll(r, fl, "waits")[0]
			r.eventually("the first run waiting", func() bool { return r.status(a.Ref()) == journal.RunWaiting })
			b := startAll(r, fl, "quick")[0]
			if tc.release {
				allDone(r, []workflow.Handle[out]{b})
			} else {
				r.idle(r.eng)
				if !looked.more(r.ctx, 5, "n") {
					t.Fatal("the worker looks no more")
				}
				if s := r.status(b.Ref()); s != journal.RunQueued {
					t.Fatalf("the second run is %s while the first holds the slot", s)
				}
			}
			if err := workflow.Send(r.ctx, r.eng, a.Ref(), approve, "yes"); err != nil {
				t.Fatal(err)
			}
			allDone(r, []workflow.Handle[out]{a, b})
		})
	}
}
