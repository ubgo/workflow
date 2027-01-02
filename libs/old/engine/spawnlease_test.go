package engine_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// slowCreate is a backend that, as a store with row locks does, lets no renewal
// through while it writes children. writes, when not nil, is what goes on
// meanwhile, and refuses the Create with an error. before, when not nil, is called
// at each Create of children, from 1, and refuses it with an error.
type slowCreate struct {
	*Backend
	row     sync.Mutex // the parent's
	writes  func(ctx context.Context, children int) error
	creates atomic.Int64
	renewed toldCount
	before  func(nth int64) error
	taken   atomic.Bool                          // the renewals find another worker on the run
	during  func(ctx context.Context, nth int64) // called with the ctx of each such Create, which then goes through
}

func (b *slowCreate) Create(ctx context.Context, runs ...backend.NewRun) ([]backend.Created, error) {
	if runs[0].Parent == nil {
		return b.Backend.Create(ctx, runs...)
	}
	if n := len(runs); n > 500 {
		return nil, fmt.Errorf("one Create of %d children", n)
	}
	nth := b.creates.Add(1)
	if b.before != nil {
		if err := b.before(nth); err != nil {
			return nil, err
		}
	}
	if b.during != nil {
		b.during(ctx, nth)
		ctx = context.WithoutCancel(ctx)
	}
	b.row.Lock()
	defer b.row.Unlock()
	if b.writes != nil {
		if err := b.writes(ctx, len(runs)); err != nil {
			return nil, err
		}
	}
	return b.Backend.Create(ctx, runs...)
}

func (b *slowCreate) Renew(ctx context.Context, run workflow.RunID, l journal.Lease, d time.Duration) (bool, error) {
	b.row.Lock()
	defer b.row.Unlock()
	defer b.renewed.Add(1)
	if b.taken.Load() {
		return false, journal.ErrLeaseLost
	}
	return b.Backend.Renew(ctx, run, l, d)
}

// fanOut spawns n children and answers how many were done.
func fanOut(ran *atomic.Int64) (parent, child workflow.Flow[int, int]) {
	child = workflow.Define("kid", func(_ workflow.Ctx, i int) (int, error) { ran.Add(1); return i, nil })
	return workflow.Define("fan", func(ctx workflow.Ctx, n int) (int, error) {
		in := make([]int, n)
		for i := range in {
			in[i] = i
		}
		g, err := workflow.Spawn(ctx, "kids", child, in, workflow.CountsOnly())
		if err != nil {
			return 0, err
		}
		all, err := workflow.Wait(ctx, "all", g.Done())
		return all.Succeeded, err
	}), child
}

// The start of a group may take longer than the lease: the pass renews it
// meanwhile, and starts every child. In one Create it would be cut off after a
// lease, and never get further than that.
func TestAGroupStartsLongerThanALease(t *testing.T) {
	const lease, n = 30 * time.Second, 1500
	r := newFakeRig(t)
	clk := &armed{fakeClock: r.fk, d: lease / 3} // the parent's keeper, which waits that long for each renewal
	be := &slowCreate{Backend: r.be}
	due := r.fk.Now().Add(lease / 3) // the parent's next renewal
	be.writes = func(_ context.Context, children int) error {
		if children > 100 { // the renewal would wait for it too long
			return fmt.Errorf("one Create of %d children on a slow store", children)
		}
		r.fk.Advance(time.Duration(children) * 2 * lease / n)
		return nil
	}
	renewals := int64(0)
	be.before = func(int64) error { // a renewal that came due during a Create gets its turn before the next one
		if now := r.fk.Now(); !now.Before(due) {
			renewals++
			due = now.Add(lease / 3)
		}
		if !within(r.ctx, waitMax, func() bool { return be.renewed.Load() >= renewals && clk.set.Load() > renewals }) {
			return errors.New("the lease was not renewed")
		}
		return nil
	}
	var left []journal.PassLeft
	eng := engine.New(be, engine.Clock(clk), engine.Poll(time.Hour), logTo(r.log), engine.Lease(lease), engine.GiveBackDelay(time.Millisecond),
		engine.Observe(func(o journal.Observed) {
			if o.Flow == "fan" && o.Left != "" {
				left = append(left, o.Left)
			}
		}))
	var ran atomic.Int64
	parent, child := fanOut(&ran)
	r.worker(eng, []workflow.Definition{parent})
	h, err := parent.Start(r.ctx, eng, n)
	if err != nil {
		t.Fatal(err)
	}
	r.eventually("the parent waits for its children", func() bool { return r.status(h.Ref()) == journal.RunWaiting })
	r.worker(eng, []workflow.Definition{child}, engine.Slots(4))
	if got, err := h.Result(r.ctx); err != nil || got != n {
		t.Fatalf("the parent saw %d of %d children done, %v; its passes ended: %v; log:\n%s", got, n, err, left, r.log)
	}
	if ran.Load() != n {
		t.Errorf("%d child bodies ran, want %d", ran.Load(), n)
	}
	if s := r.log.String(); strings.Contains(s, "gave the run back") {
		t.Errorf("a pass was cut off while it started the children:\n%s", s)
	}
}

// spawned starts a group of n children on be, which keeps the size of each part it wrote.
func spawned(r *rig, be *slowCreate, n int, took func(part int) time.Duration) []int {
	r.t.Helper()
	var parts []int // written by the parent's pass alone
	be.writes = func(_ context.Context, children int) error {
		if parts = append(parts, children); took != nil {
			r.fk.Advance(took(len(parts)))
		}
		return nil
	}
	r.eng = r.engineOn(be, engine.GiveBackDelay(time.Millisecond), engine.Lease(30*time.Second))
	var ran atomic.Int64
	parent, _ := fanOut(&ran)
	r.worker(r.eng, []workflow.Definition{parent})
	h, err := parent.Start(r.ctx, r.eng, n)
	if err != nil {
		r.t.Fatal(err)
	}
	r.eventually("the parent waits for its children", func() bool { return r.status(h.Ref()) == journal.RunWaiting })
	return parts
}

// On a store that is fast the parts of a group grow, up to 500 children. They keep their
// size after one that took a thirtieth of the lease, and begin with 100 again after one
// that took a tenth.
func TestThePartsOfAGroupGrowWhileTheStoreIsFast(t *testing.T) {
	r := newFakeRig(t)
	parts := spawned(r, &slowCreate{Backend: r.be}, 2500, func(part int) time.Duration {
		return map[int]time.Duration{1: 990 * time.Millisecond, 2: time.Second, 4: 2990 * time.Millisecond, 5: 3 * time.Second}[part]
	})
	if want := []int{100, 200, 200, 400, 400, 100, 200, 400, 500}; !slices.Equal(parts, want) {
		t.Errorf("the group started in parts of %v, want %v", parts, want)
	}
}

// A pass that goes on with a group finds the children that are there at once. That says
// nothing of how long new ones take, so the parts do not grow until some are made.
func TestThePartsOfAGroupDoNotGrowOverChildrenThatAreThere(t *testing.T) {
	r := newRig(t)
	be := &slowCreate{Backend: r.be, before: func(nth int64) error {
		if nth == 4 {
			return errNetwork
		}
		return nil
	}}
	parts := spawned(r, be, 1000, nil)
	if want := []int{100, 200, 400, 100, 100, 100, 100, 100, 100, 100, 100, 200}; !slices.Equal(parts, want) {
		t.Errorf("the group started in parts of %v, want %v", parts, want)
	}
}

// interrupted is a rig whose nth Create of children first does what during says.
func interrupted(t *testing.T, n int64, giveBack time.Duration, during func() error) (*rig, *engine.Engine) {
	r := newRig(t)
	be := &slowCreate{Backend: r.be, before: func(nth int64) error {
		if nth == n {
			return during()
		}
		return nil
	}}
	return r, r.engineOn(be, engine.GiveBackDelay(giveBack))
}

// kidsBy counts the runs of the children by status.
func kidsBy(r *rig) map[journal.RunStatus]int {
	by := map[journal.RunStatus]int{}
	var after workflow.RunID
	for {
		p, err := r.eng.Query(r.ctx, backend.RunQuery{Flow: "kid", After: after})
		if err != nil {
			r.t.Fatal(err)
		}
		for _, k := range p.Runs {
			by[k.Status]++
		}
		if after = p.Next; after == "" {
			return by
		}
	}
}

var errNetwork = errors.New("the network is gone")

// A pass that ends between two parts of a group leaves the children it made; the
// next one makes the rest, and no child twice.
func TestAGroupGoesOnFromTheChildrenThatAreThere(t *testing.T) {
	const n = 450
	r, eng := interrupted(t, 3, 300*time.Millisecond, func() error { return errNetwork })
	var ran atomic.Int64
	parent, child := fanOut(&ran)
	r.worker(eng, []workflow.Definition{parent, child}, engine.Slots(4))
	h, err := parent.Start(r.ctx, eng, n)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := h.Result(r.ctx); err != nil || got != n {
		t.Fatalf("the parent saw %d of %d children done, %v", got, n, err)
	}
	if by := kidsBy(r); ran.Load() != n || by[journal.RunDone] != n || len(by) != 1 {
		t.Errorf("%d child bodies ran of the runs %v, want %d, all done", ran.Load(), by, n)
	}
}

// A parent cancelled between two parts of a group leaves no child alive.
func TestAGroupCancelledWhileItStarts(t *testing.T) {
	var h workflow.Handle[int]
	var eng *engine.Engine
	started := make(chan struct{})
	r, eng := interrupted(t, 2, time.Millisecond, func() error {
		<-started
		return eng.Cancel(context.Background(), h.Ref())
	})
	var ran atomic.Int64
	parent, _ := fanOut(&ran)
	r.worker(eng, []workflow.Definition{parent}) // no worker runs a child
	h, err := parent.Start(r.ctx, eng, 350)
	close(started)
	if err != nil {
		t.Fatal(err)
	}
	r.eventually("the parent is cancelled", func() bool { return r.status(h.Ref()) == journal.RunCancelled })
	if by := kidsBy(r); by[journal.RunCancelled] < 100 || len(by) != 1 {
		t.Errorf("the children of a cancelled parent: %v, want all cancelled", by)
	}
}

// A parent reset between two parts of a group: its new attempt gets every child,
// and none twice.
func TestAGroupResetWhileItStarts(t *testing.T) {
	const n = 350
	r, eng := interrupted(t, 3, time.Hour, func() error { return errNetwork })
	var ran atomic.Int64
	parent, child := fanOut(&ran)
	r.worker(eng, []workflow.Definition{parent, child}, engine.Slots(4))
	h, err := parent.Start(r.ctx, eng, n)
	if err != nil {
		t.Fatal(err)
	}
	r.eventually("the first two parts ran", func() bool { return kidsBy(r)[journal.RunDone] == 100+200 })
	r.eventually("the pass gave the run back", func() bool { return r.status(h.Ref()) != journal.RunRunning })
	if err := eng.Reset(r.ctx, h.Ref(), journal.ResetRequest{From: "kids#0", KeepDone: true}); err != nil {
		t.Fatal(err)
	}
	if got, err := h.Result(r.ctx); err != nil || got != n {
		t.Fatalf("the parent saw %d of %d children done, %v", got, n, err)
	}
	if by := kidsBy(r); ran.Load() != n || by[journal.RunDone] != n || len(by) != 1 {
		t.Errorf("%d child bodies ran of the runs %v, want %d, all done", ran.Load(), by, n)
	}
}

// A child of the first part that still runs its old attempt holds up the parent,
// not the start of the children after it.
func TestAGroupStartsPastAChildThatStillStops(t *testing.T) {
	r := newRig(t)
	const few, all = 2, 250
	var size atomic.Int64
	size.Store(few)
	entered, release := make(chan struct{}, 9), make(chan struct{})
	var first atomic.Bool
	child := workflow.Define("kid", func(ctx workflow.Ctx, i int) (int, error) {
		return workflow.Run(ctx, "work", func(context.Context) (int, error) {
			if i == 0 && first.CompareAndSwap(false, true) {
				entered <- struct{}{}
				hold(t, release)
			}
			return i, nil
		})
	})
	parent := workflow.Define("fan", func(ctx workflow.Ctx, _ int) (int, error) {
		in := make([]int, size.Load())
		for i := range in {
			in[i] = i
		}
		g, err := workflow.Spawn(ctx, "kids", child, in, workflow.CountsOnly())
		if err != nil {
			return 0, err
		}
		got, err := workflow.Wait(ctx, "all", g.Done())
		return got.Succeeded, err
	})
	r.worker(r.eng, []workflow.Definition{parent, child}, engine.Slots(4))
	h, err := parent.Start(r.ctx, r.eng, 0)
	if err != nil {
		t.Fatal(err)
	}
	recv(t, entered, "the first child")
	r.eventually("the parent waits", func() bool { return r.status(h.Ref()) == journal.RunWaiting })
	size.Store(all)
	if err := r.eng.Reset(r.ctx, h.Ref(), journal.ResetRequest{From: "kids#0"}); err != nil {
		t.Fatal(err)
	}
	r.eventually("every other child is done", func() bool { return kidsBy(r)[journal.RunDone] == all-1 })
	close(release)
	if got, err := h.Result(r.ctx); err != nil || got != all {
		t.Fatalf("the parent saw %d of %d children done, %v", got, all, err)
	}
}

// picky is an input its flow cannot read when it is negative.
type picky int

func (p *picky) UnmarshalJSON(b []byte) error {
	n, err := strconv.Atoi(string(b))
	if *p = picky(n); err == nil && n < 0 {
		err = errors.New("a negative number")
	}
	return err
}

// One input the child's code cannot read stops the parent before any child has
// started, wherever in a big group it stands.
func TestAGroupWithAnUnreadableInputStartsNoChild(t *testing.T) {
	for name, bad := range map[string][]int{"second part": {150}, "last": {249}, "more than a part": {240, 249, 7}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := newRig(t)
			var ran atomic.Int64
			child := workflow.Define("kid", func(_ workflow.Ctx, i picky) (int, error) { ran.Add(1); return int(i), nil })
			parent := workflow.Define("fan", func(ctx workflow.Ctx, _ int) (int, error) {
				in := make([]picky, 250)
				for i := range in {
					in[i] = picky(i)
				}
				for _, i := range bad {
					in[i] = -1
				}
				_, err := workflow.Spawn(ctx, "kids", child, in)
				return 0, err
			})
			r.worker(r.eng, []workflow.Definition{parent, child}, engine.Slots(4))
			h, err := parent.Start(r.ctx, r.eng, 0)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := h.Result(r.ctx); !errors.Is(err, workflow.ErrChanged) {
				t.Fatalf("the parent: %v, want ErrChanged", err)
			}
			if by := kidsBy(r); ran.Load() != 0 || len(by) != 0 {
				t.Errorf("%d child bodies ran of the runs %v, want none", ran.Load(), by)
			}
		})
	}
}

// The same after a reset, when the input that cannot be read is the last one alone:
// no part before it has started.
func TestAResetGroupWithAnUnreadableLastInputStartsNoChild(t *testing.T) {
	r := newRig(t)
	const n = 250
	var ran atomic.Int64
	var last atomic.Int64
	last.Store(n)
	child := workflow.Define("kid", func(_ workflow.Ctx, i picky) (int, error) { ran.Add(1); return int(i), nil })
	parent := workflow.Define("fan", func(ctx workflow.Ctx, _ int) (int, error) {
		in := make([]picky, n)
		for i := range in {
			in[i] = picky(i)
		}
		in[n-1] = picky(last.Load())
		g, err := workflow.Spawn(ctx, "kids", child, in, workflow.CountsOnly())
		if err != nil {
			return 0, err
		}
		got, err := workflow.Wait(ctx, "all", g.Done())
		return got.Succeeded, err
	})
	r.worker(r.eng, []workflow.Definition{parent, child}, engine.Slots(4))
	h, err := parent.Start(r.ctx, r.eng, 0)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := h.Result(r.ctx); err != nil || got != n {
		t.Fatalf("the parent saw %d of %d children done, %v", got, n, err)
	}
	last.Store(-1)
	if err := r.eng.Reset(r.ctx, h.Ref(), journal.ResetRequest{From: "kids#0"}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.Result(r.ctx); !errors.Is(err, workflow.ErrChanged) {
		t.Fatalf("the parent: %v, want ErrChanged", err)
	}
	if ran.Load() != n {
		t.Errorf("%d child bodies ran again, want none", ran.Load()-n)
	}
}

// A pass that was stopped during one part starts no other.
func TestAStoppedPassStartsNoFurtherPart(t *testing.T) {
	r := newRig(t)
	in := make(chan struct{})
	be := &slowCreate{Backend: r.be, during: func(ctx context.Context, nth int64) {
		if nth == 2 {
			close(in)
			<-ctx.Done()
		}
	}}
	eng := r.engineOn(be, engine.Lease(3*time.Second)) // the cancel is seen at a renewal
	var ran atomic.Int64
	parent, _ := fanOut(&ran)
	h, err := parent.Start(r.ctx, eng, 350)
	if err != nil {
		t.Fatal(err)
	}
	r.worker(eng, []workflow.Definition{parent})
	recv(t, in, "the second part")
	if err := eng.Cancel(r.ctx, h.Ref()); err != nil {
		t.Fatal(err)
	}
	r.eventually("the parent is cancelled", func() bool { return r.status(h.Ref()) == journal.RunCancelled })
	if n := be.creates.Load(); n != 2 {
		t.Errorf("%d parts were started, want 2", n)
	}
}

// When not even one part fits into the lease, no pass gets further. The log says so.
func TestAPartLongerThanTheLeaseIsLogged(t *testing.T) {
	const lease = time.Second
	r := newRig(t)
	be := &slowCreate{Backend: r.be, writes: func(ctx context.Context, _ int) error { <-ctx.Done(); return ctx.Err() }}
	eng := r.engineOn(be, engine.Lease(lease))
	var ran atomic.Int64
	parent, _ := fanOut(&ran)
	r.worker(eng, []workflow.Definition{parent})
	if _, err := parent.Start(r.ctx, eng, 150); err != nil {
		t.Fatal(err)
	}
	r.eventually("a line in the log", func() bool { return strings.Contains(r.log.String(), "lost its lease while it started children") })
}

// A renewal that finds another worker on the run stops the pass between two parts
// of a group. The log says so, as when the pass finds its lease run out.
func TestAGroupCutOffByAnotherWorkerIsLogged(t *testing.T) {
	r := newRig(t)
	be := &slowCreate{Backend: r.be}
	be.during = func(ctx context.Context, nth int64) {
		if nth == 1 {
			be.taken.Store(true)
			<-ctx.Done()
		}
	}
	eng := engine.New(be, engine.Poll(10*time.Millisecond), logTo(r.log), engine.Lease(3*time.Second))
	var ran atomic.Int64
	parent, _ := fanOut(&ran)
	r.worker(eng, []workflow.Definition{parent})
	if _, err := parent.Start(r.ctx, eng, 150); err != nil {
		t.Fatal(err)
	}
	r.eventually("a line in the log", func() bool { return strings.Contains(r.log.String(), "lost its lease while it started children") })
}
