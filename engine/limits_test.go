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
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/limits"
	"github.com/ubgo/workflow/journal"
)

// gauge counts the bodies inside a section at once and the most seen.
type gauge struct {
	mu        sync.Mutex
	now, most int
}

func (g *gauge) in() {
	defer changed() // after the unlock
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
	within(ctx, waitMax, func() bool { return g.max() > 1 || b.of("n") >= from+3 })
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
	if n := len(r.runsOf("lim-skip")); n != 1 {
		t.Fatalf("%d runs after a start that was skipped, want 1", n)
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
	for name, l := range map[string]backend.Limit{"MaxRuns(-1)": backend.MaxRuns(-1), "the zero Limit": {}} {
		err := r.eng.SetLimit(r.ctx, "lim-set:k", l)
		if !errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), "MaxRuns") || !strings.Contains(err.Error(), `"lim-set:k"`) {
			t.Errorf("%s: %v, want ErrMisuse that names the key and what to give", name, err)
		}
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

// A maximum that MaxOf once gave stays when it gives none any more. Of two whose prefix
// fits a key the first answers alone.
func TestMaxOfStaysAndTheFirstAnswersAlone(t *testing.T) {
	r := newRig(t)
	entered, release := make(chan struct{}, 9), make(chan struct{})
	fl := workflow.Define("lim-stays", func(ctx workflow.Ctx, v in) (out, error) {
		return workflow.Run(ctx, "work", func(context.Context) (out, error) {
			entered <- struct{}{}
			hold(t, release)
			return out{}, nil
		})
	}).LimitBy(1, func(in) string { return "a:b:c" })
	var asked, other atomic.Int32
	first := engine.MaxOf("a:b:", func(context.Context, string) (backend.Limit, error) {
		if asked.Add(1) == 1 {
			return backend.MaxRuns(3), nil
		}
		return backend.Limit{}, errors.New("settings table down")
	})
	second := engine.MaxOf("a:", func(context.Context, string) (backend.Limit, error) {
		other.Add(1)
		return backend.MaxRuns(1), nil
	})
	r.worker(r.eng, defs(fl), first, second)
	hs := startAll(r, fl, "1")
	recv(t, entered, "the run that MaxOf answered for")
	hs = append(hs, startAll(r, fl, "2", "3")...)
	for range 2 {
		recv(t, entered, "a run beside it, under the maximum that stays")
	}
	if asked.Load() < 2 || other.Load() != 0 {
		t.Errorf("the first was asked %d times and the second %d, want the first for each run and the second never", asked.Load(), other.Load())
	}
	close(release)
	allDone(r, hs)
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

// twoWaits is version v of "mv": it waits for two signals when its input
// says so, and ends at once otherwise; version 1 under a limit of 1.
func twoWaits(v int, sig workflow.Signal[string]) workflow.Flow[in, out] {
	fl := workflow.Define("mv", func(ctx workflow.Ctx, x in) (out, error) {
		if x.ID == "waits" {
			for _, name := range []string{"one", "two"} {
				if _, err := workflow.Wait(ctx, name, sig); err != nil {
					return out{}, err
				}
			}
		}
		return out{N: v}, nil
	}, workflow.Version(v), workflow.Accepts(sig))
	if v == 1 {
		fl = fl.LimitBy(1, func(in) string { return "mv:k" })
	}
	return fl
}

// A run moved to a version without LimitBy gives back the slot it held
// under the old one at its next claim: a waiter of the key runs while the
// moved run still waits.
func TestMovedWithoutLimitsGivesBackSlots(t *testing.T) {
	r := newRig(t)
	sig := workflow.NewSignal[string]("go")
	v1, v2 := twoWaits(1, sig), twoWaits(2, sig)
	r.worker(r.eng, defs(v1, v2))
	a := startAll(r, v1, "waits")[0]
	r.eventually("the first run waiting", func() bool { return r.status(a.Ref()) == journal.RunWaiting })
	b := startAll(r, v1, "quick")[0]
	r.idle(r.eng)
	if s := r.status(b.Ref()); s != journal.RunQueued {
		t.Fatalf("the second run is %s while the first holds the key", s)
	}
	if err := r.eng.Move(r.ctx, a.Ref(), 2); err != nil {
		t.Fatal(err)
	}
	if err := workflow.Send(r.ctx, r.eng, a.Ref(), sig, "one"); err != nil {
		t.Fatal(err)
	}
	allDone(r, []workflow.Handle[out]{b})
	// the pass that gave the slot back may not be over yet
	r.eventually("the moved run waiting for its second signal", func() bool { return r.status(a.Ref()) == journal.RunWaiting })
}

// movedAtAdmission moves the next run to version 2, once it is told to: after a worker
// claimed the run and before the worker asks for its slots.
type movedAtAdmission struct {
	*Backend
	next atomic.Bool
}

func (b *movedAtAdmission) Admit(ctx context.Context, a backend.Admission) (bool, []journal.Change, error) {
	if b.next.CompareAndSwap(true, false) {
		if err := b.Backend.Move(ctx, a.Run, 2); err != nil {
			return false, nil, err
		}
	}
	return b.Backend.Admit(ctx, a)
}

// A run is moved to a version without LimitBy while a worker of the old version
// asks for its slot, and the key is full. The run waits for no key: a worker of the
// new version runs it while the holder still has the slot.
func TestMovedBeforeItsAdmissionWaitsForNoKey(t *testing.T) {
	r := newFakeRig(t)
	sig := workflow.NewSignal[string]("go")
	v1, v2 := twoWaits(1, sig), twoWaits(2, sig)
	be := &movedAtAdmission{Backend: r.be}
	eng := r.engineOn(be)
	r.worker(eng, defs(v1, v2))
	holder := startAll(r, v1, "waits")[0]
	r.idle(eng)
	r.fk.Advance(time.Second)
	be.next.Store(true)
	b := startAll(r, v1, "quick")[0]
	r.idle(eng)
	if be.next.Load() {
		t.Fatal("no worker asked for the slot of the second run: the case shows nothing")
	}
	if s, h := r.status(b.Ref()), r.status(holder.Ref()); s != journal.RunDone || h != journal.RunWaiting {
		t.Fatalf("the moved run is %s and the holder %s, want done and waiting", s, h)
	}
}

// A run that waits for a full key still ends cancelled at its whole-run
// timeout: the claim takes it again no later than the timeout's end, and
// the timeout is checked before admission.
func TestTimeoutWhileWaitingForASlot(t *testing.T) {
	r := newFakeRig(t)
	sig := workflow.NewSignal[string]("go")
	waits := func(ctx workflow.Ctx, x in) (out, error) {
		_, err := workflow.Wait(ctx, "ok", sig)
		return out{N: 1}, err
	}
	key := func(in) string { return "to:k" }
	timed := workflow.Define("to-timed", waits, workflow.Accepts(sig), workflow.Timeout(time.Minute)).
		LimitBy(1, key, workflow.ReleaseWhileWaiting())
	holder := workflow.Define("to-holder", waits, workflow.Accepts(sig)).LimitBy(1, key)
	r.worker(r.eng, defs(timed, holder))
	tr, err := timed.Start(r.ctx, r.eng, in{ID: "t"})
	if err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	if _, err := holder.Start(r.ctx, r.eng, in{ID: "h"}); err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	if err := workflow.Send(r.ctx, r.eng, tr.Ref(), sig, "yes"); err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	if s := r.status(tr.Ref()); s != journal.RunQueued {
		t.Fatalf("the timed run is %s while the holder has the key, want queued", s)
	}
	for range 3 {
		r.advance(25 * time.Second)
	}
	if s := r.status(tr.Ref()); s != journal.RunCancelled {
		t.Fatalf("past its whole-run timeout the run waiting for a slot is %s, want cancelled", s)
	}
}

// A run refused because HeldOutside fills its key is not claimed again at
// every poll: the claim passes it over until its RecheckAt, then admits it
// once the outside holders are gone.
func TestHeldOutsideWaitsForRecheck(t *testing.T) {
	r := newFakeRig(t)
	var held atomic.Int32
	var asked atomic.Int32
	held.Store(1)
	outside := func(context.Context, string) (int, error) {
		asked.Add(1)
		return int(held.Load()), nil
	}
	fl := tickFlow("ho").LimitBy(1, func(in) string { return "ho:k" })
	r.worker(r.eng, defs(fl), engine.HeldOutside(outside))
	h, err := fl.Start(r.ctx, r.eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	first := asked.Load()
	if first == 0 || r.status(h.Ref()) != journal.RunQueued {
		t.Fatalf("under an outside holder: asked %d times, run %s; want asked, queued", first, r.status(h.Ref()))
	}
	for range 5 {
		r.advance(time.Second)
	}
	if n := asked.Load(); n != first {
		t.Fatalf("HeldOutside asked %d times in 5 seconds after the refusal, want none before RecheckAt: the worker spins", n-first)
	}
	held.Store(0)
	r.advance(30 * time.Second)
	if s := r.status(h.Ref()); s != journal.RunDone {
		t.Fatalf("after the outside holder left the run is %s, want done", s)
	}
}

type wideIn struct{ ID int }

// When the run's own version cannot decode its input as the worker computes the
// limit keys, the run ends as changed, not as failed, just as when its body cannot
// decode it.
func TestLimitKeysDecodeMismatchIsChanged(t *testing.T) {
	r := newRig(t)
	v1 := workflow.Define("dm", func(ctx workflow.Ctx, x in) (out, error) { return out{N: 1}, nil }, workflow.Version(1))
	v2 := workflow.Define("dm", func(ctx workflow.Ctx, x wideIn) (out, error) { return out{N: 2}, nil },
		workflow.Version(2), workflow.UpgradeFrom(1)).LimitBy(1, func(wideIn) string { return "dm:k" })
	h, err := v1.Start(r.ctx, r.eng, in{ID: "not a number"})
	if err != nil {
		t.Fatal(err)
	}
	r.worker(r.eng, defs(v2))
	r.eventually("the run settled", func() bool { return r.status(h.Ref()).Stopped() })
	if s := r.status(h.Ref()); s != journal.RunChanged {
		t.Fatalf("a run whose input the body of its pin cannot decode for its limit keys is %s, want changed", s)
	}
}

const (
	mayBlock = "a run waits for a limit whose holder waits for a child"
	forever  = "a run waits for ever: its own parent holds the limit"
)

// warned advances one housekeeping round and counts the two warnings so far.
func warned(r *rig) (may, ever int) {
	r.advance(5 * time.Minute)
	return strings.Count(r.log.String(), mayBlock), strings.Count(r.log.String(), forever)
}

// A parent holds the account and waits for its child, the child waits for the
// talk, and the talk's holder for the account. The engine cannot
// open that, but it says so, once.
func TestAParentThatHoldsALimitIsNamed(t *testing.T) {
	r := newFakeRig(t)
	sig := workflow.NewSignal[string]("go")
	account, talk := func(in) string { return "account" }, func(in) string { return "talk" }
	child := workflow.Define("lw-child", func(workflow.Ctx, in) (out, error) { return out{}, nil }).LimitBy(1, talk)
	parent := workflow.Define("lw-parent", func(c workflow.Ctx, v in) (out, error) { return workflow.Call(c, "child", child, v) }).LimitBy(1, account)
	answer := workflow.Define("lw-answer", func(c workflow.Ctx, v in) (out, error) {
		_, err := workflow.Wait(c, "w", sig)
		return out{}, err
	}, workflow.Accepts(sig)).LimitBy(1, talk).LimitBy(1, account, workflow.ReleaseWhileWaiting())
	r.worker(r.eng, defs(child, parent, answer))
	q := startAll(r, answer, "q")[0]
	r.idle(r.eng)
	p := startAll(r, parent, "p")[0]
	r.idle(r.eng)
	if err := workflow.Send(r.ctx, r.eng, q.Ref(), sig, "x"); err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	w, err := limits.WaitOf(r.ctx, r.eng.Backend(), q.Ref())
	if err != nil {
		t.Fatal(err)
	}
	if w.Key != "account" || w.Held != 1 || w.Max != backend.MaxRuns(1) || len(w.Holders) != 1 || w.Holders[0].Ref.ID != p.Ref().ID ||
		w.Holders[0].Status != journal.RunWaiting || w.Holders[0].Child == "" || w.Holders[0].Ancestor || w.Forever() {
		t.Errorf("WaitOf = %+v, want the account, held by the parent, which waits for its child", w)
	}
	if info, err := r.eng.Info(r.ctx, q.Ref()); err != nil || info.WaitingFor != "a slot of limit account" {
		t.Errorf("WaitingFor = %q, %v", info.WaitingFor, err)
	}
	if none, err := limits.WaitOf(r.ctx, r.eng.Backend(), p.Ref()); err != nil || none.Key != "" {
		t.Errorf("WaitOf of a run that waits for no limit: %+v, %v", none, err)
	}
	for range 2 {
		if may, ever := warned(r); may != 1 || ever != 0 {
			t.Fatalf("warnings: %d may, %d for ever, want 1 and 0\n%s", may, ever, r.log.String())
		}
	}
}

// A child that needs the limit its own parent holds waits for ever, also as one
// of a group and two levels down. A call with a time limit ends by itself.
func TestAWaitForOnesOwnParentIsForEver(t *testing.T) {
	key := func(in) string { return "tenant" }
	leaf := workflow.Define("lw-leaf", func(workflow.Ctx, in) (out, error) { return out{}, nil }).LimitBy(1, key)
	call := func(opts ...workflow.ChildOption) func(workflow.Ctx, in) (out, error) {
		return func(c workflow.Ctx, v in) (out, error) { return workflow.Call(c, "leaf", leaf, v, opts...) }
	}
	middle := workflow.Define("lw-middle", call())
	for name, c := range map[string]struct {
		top  func(workflow.Ctx, in) (out, error)
		ever bool
	}{
		"its child":       {call(), true},
		"two levels down": {func(c workflow.Ctx, v in) (out, error) { return workflow.Call(c, "middle", middle, v) }, true},
		"one of a group": {func(c workflow.Ctx, v in) (out, error) {
			g, err := workflow.Spawn(c, "all", leaf, []in{v})
			if err != nil {
				return out{}, err
			}
			_, err = workflow.Wait(c, "done", g.Done())
			return out{}, err
		}, true},
		"a call with a time limit": {call(workflow.Timeout(time.Hour)), false},
	} {
		t.Run(name, func(t *testing.T) {
			r := newFakeRig(t)
			top := workflow.Define("lw-top", c.top).LimitBy(1, key)
			r.worker(r.eng, defs(leaf, middle, top))
			p := startAll(r, top, "p")[0]
			r.idle(r.eng)
			page, err := r.be.Query(r.ctx, backend.RunQuery{Flow: "lw-leaf"})
			if err != nil || len(page.Runs) != 1 {
				t.Fatalf("the leaf's runs: %v, %v", page.Runs, err)
			}
			w, err := limits.WaitOf(r.ctx, r.eng.Backend(), workflow.RunRef{ID: page.Runs[0].ID})
			if err != nil || len(w.Holders) != 1 || w.Holders[0].Ref.ID != p.Ref().ID || w.Holders[0].Child == "" {
				t.Fatalf("WaitOf = %+v, %v, want the parent as holder", w, err)
			}
			if w.Holders[0].Ancestor != c.ever || w.Forever() != c.ever {
				t.Errorf("ancestor %v, for ever %v, want %v", w.Holders[0].Ancestor, w.Forever(), c.ever)
			}
			may, ever := warned(r)
			if want := map[bool][2]int{true: {0, 1}, false: {1, 0}}[c.ever]; may != want[0] || ever != want[1] {
				t.Errorf("warnings: %d may, %d for ever, want %v\n%s", may, ever, want, r.log.String())
			}
		})
	}
}

// manyFull is a backend on which 100 more limits are full, the first ones by the
// order of the keys, each waited for by a run that is gone when it is looked at.
type manyFull struct {
	*Backend
	mu    sync.Mutex
	round time.Time   // when the last Waiters had to be over
	looks []time.Time // when each look at one of those runs since then had to be
}

func (b *manyFull) Waiters(ctx context.Context, after string, n int) ([]backend.RunRow, error) {
	end, _ := ctx.Deadline()
	b.mu.Lock()
	b.round, b.looks = end, nil
	b.mu.Unlock()
	var rows []backend.RunRow
	for i := range 100 {
		if key := fmt.Sprintf("a%02d", i); key > after && len(rows) < n {
			rows = append(rows, backend.RunRow{ID: workflow.RunID("gone-" + key), FullKey: key})
		}
	}
	if len(rows) == n {
		return rows, nil
	}
	more, err := b.Backend.Waiters(ctx, after, n-len(rows))
	return append(rows, more...), err
}

func (b *manyFull) Get(ctx context.Context, ref workflow.RunRef) (backend.RunRow, error) {
	if strings.HasPrefix(string(ref.ID), "gone-") {
		end, _ := ctx.Deadline()
		b.mu.Lock()
		b.looks = append(b.looks, end)
		b.mu.Unlock()
	}
	return b.Backend.Get(ctx, ref)
}

// The check of full limits looks at 100 keys a round and goes on behind them in the
// next one, so it comes to every key. All of a round has to be over at one time,
// however many keys it looks at, since the worker takes no run meanwhile.
func TestTheCheckOfFullLimitsComesToEveryKey(t *testing.T) {
	r := newFakeRig(t)
	be := &manyFull{Backend: r.be}
	r.eng = r.engineOn(be)
	key := func(in) string { return "tenant" } // behind the others
	leaf := workflow.Define("lw-leaf", func(workflow.Ctx, in) (out, error) { return out{}, nil }).LimitBy(1, key)
	top := workflow.Define("lw-top", func(c workflow.Ctx, v in) (out, error) { return workflow.Call(c, "leaf", leaf, v) }).LimitBy(1, key)
	r.worker(r.eng, defs(leaf, top))
	startAll(r, top, "p")
	r.idle(r.eng)
	if _, ever := warned(r); ever != 0 {
		t.Fatalf("the first round warned %d times: it looked at more than 100 keys", ever)
	}
	be.mu.Lock()
	if len(be.looks) != 100 {
		t.Errorf("the first round looked at %d keys, want 100", len(be.looks))
	}
	for i, end := range be.looks {
		if !end.Equal(be.round) {
			t.Errorf("look %d has until %v, the round until %v", i, end, be.round)
			break
		}
	}
	be.mu.Unlock()
	for round := range 5 { // the second round of each walk finds it, and says so once
		if _, ever := warned(r); ever != 1 {
			t.Fatalf("%d warnings in round %d, want 1\n%s", ever, round+2, r.log.String())
		}
	}
}

// afterClaim calls then once between the first claim that takes a run and the
// worker that asked for it, and counts the admissions. asks makes every claim
// leave NoLimits unsaid, so the worker asks for an admission as it always may.
type afterClaim struct {
	*Backend
	asks   bool
	once   sync.Once
	then   func(backend.Claimed)
	admits atomic.Int32
}

func (b *afterClaim) Claim(ctx context.Context, req backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
	cs, changed, err := b.Backend.Claim(ctx, req)
	for i := range cs {
		if b.asks {
			cs[i].NoLimits = false
		}
		b.once.Do(func() { b.then(cs[i]) })
	}
	return cs, changed, err
}

func (b *afterClaim) Admit(ctx context.Context, a backend.Admission) (bool, []journal.Change, error) {
	b.admits.Add(1)
	return b.Backend.Admit(ctx, a)
}

// A run that names no limit is not admitted, and that changes no outcome: with
// the admission and without it, a run cancelled between the claim and the body
// ends the same way.
func TestNoAdmissionChangesNoOutcome(t *testing.T) {
	for _, asks := range []bool{true, false} {
		t.Run(fmt.Sprintf("admitted=%v", asks), func(t *testing.T) {
			r := newRig(t)
			b := &afterClaim{Backend: r.be, asks: asks, then: func(c backend.Claimed) {
				if _, err := r.be.Cancel(r.ctx, c.Row.ID); err != nil {
					t.Error(err)
				}
			}}
			eng := engine.New(b, logTo(r.log), engine.Poll(10*time.Millisecond), engine.Lease(3*time.Second))
			job := workflow.Define("free", func(ctx workflow.Ctx, v in) (out, error) {
				<-ctx.Done()
				return out{}, ctx.Err()
			})
			h, err := job.Start(r.ctx, eng, in{ID: "o1"})
			if err != nil {
				t.Fatal(err)
			}
			r.worker(eng, defs(job))
			r.eventually("the run is cancelled", func() bool { return r.status(h.Ref()) == workflow.StatusCancelled })
			if n := b.admits.Load(); n > 0 != asks {
				t.Errorf("%d admissions", n)
			}
		})
	}
}

// A claim answered after its first renewal was due is asked about, limits or
// not: the admission is then the first to hear whether the run is still this
// worker's.
func TestASlowClaimIsAdmitted(t *testing.T) {
	for _, c := range []struct {
		took   time.Duration
		admits int32
	}{{0, 0}, {19 * time.Second, 0}, {21 * time.Second, 1}} {
		r := newFakeRig(t)
		b := &afterClaim{Backend: r.be, then: func(backend.Claimed) { r.fk.Advance(c.took) }}
		eng := engine.New(b, logTo(r.log), engine.Clock(r.fk), engine.Lease(time.Minute))
		job := workflow.Define("slow", func(ctx workflow.Ctx, v in) (out, error) { return out{}, nil })
		h, err := job.Start(r.ctx, eng, in{ID: "o1"})
		if err != nil {
			t.Fatal(err)
		}
		r.worker(eng, defs(job))
		r.eventually("the run is done", func() bool { return r.status(h.Ref()) == workflow.StatusDone })
		if n := b.admits.Load(); n != c.admits {
			t.Errorf("a claim that took %v of a lease of a minute: %d admissions, want %d", c.took, n, c.admits)
		}
	}
}

// The body decides whether a run is limited: one started by a release that
// limited nothing is admitted under the keys the body names now.
func TestABodyThatLimitsAsksForAnUnlimitedRun(t *testing.T) {
	r, b := newLooksRig(t)
	before := workflow.Define("limited-since", func(ctx workflow.Ctx, v in) (out, error) { return out{}, nil })
	var refs []workflow.RunRef
	for range 6 {
		h, err := before.Start(r.ctx, r.eng, in{ID: "o1"})
		if err != nil {
			t.Fatal(err)
		}
		refs = append(refs, h.Ref())
	}
	g := &gauge{}
	since := workflow.Define("limited-since", func(ctx workflow.Ctx, v in) (out, error) {
		g.sit(ctx, b)
		return out{}, nil
	}).LimitBy(1, func(in) string { return "one" })
	r.worker(r.eng, defs(since))
	r.eventually("every run is done", func() bool {
		for _, ref := range refs {
			if r.status(ref) != workflow.StatusDone {
				return false
			}
		}
		return true
	})
	if n := g.max(); n != 1 {
		t.Errorf("%d runs at once under a limit of 1", n)
	}
}
