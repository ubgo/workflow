package engine_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/history"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// lateLease is a lease whose holder stops five seconds before its end.
const lateLease = 30 * time.Second

// unheard is a clock on which a timer of at least from never fires: the goroutine
// that waits for it did not get its turn yet, as on a machine that was suspended
// or has too much to do. The time itself is right.
type unheard struct {
	*clock.Fake
	from time.Duration
}

func (c unheard) NewTimer(d time.Duration) clock.Timer {
	if d >= c.from {
		return silentTimer{}
	}
	return c.Fake.NewTimer(d)
}

type silentTimer struct{}

func (silentTimer) C() <-chan time.Time { return nil }
func (silentTimer) Stop() bool          { return true }

// lateAnswers lets a test spend time, or do more, between what the backend did
// and its answer, during the first pass that took a run. Until that pass gave
// the run back or settled it, no other claim here finds it.
type lateAnswers struct {
	*memory.Backend
	claimed, admitted, now func() // nil: at once

	took     atomic.Int32 // claims that took a run
	over     atomic.Bool  // the first pass wrote its settlement
	settled  chan error   // the first pass's settlement, as the backend answered it
	reclaims []int        // by claim that took a run: the workers it says died with the job
	mu       sync.Mutex
}

func newLateAnswers(be *memory.Backend) *lateAnswers {
	return &lateAnswers{Backend: be, settled: make(chan error, 2)}
}

// first runs f once, while the first pass holds its run.
func (b *lateAnswers) first(f *func()) {
	b.mu.Lock()
	fn := *f
	if b.took.Load() != 1 || b.over.Load() {
		fn = nil
	} else {
		*f = nil
	}
	b.mu.Unlock()
	if fn != nil {
		fn()
	}
}

func (b *lateAnswers) Claim(ctx context.Context, r backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
	if b.took.Load() == 1 && !b.over.Load() {
		return nil, nil, nil
	}
	cs, ch, err := b.Backend.Claim(ctx, r)
	for _, c := range cs {
		b.mu.Lock()
		b.reclaims = append(b.reclaims, c.Begun.BodyReclaims)
		b.mu.Unlock()
		b.took.Add(1)
		b.first(&b.claimed)
	}
	return cs, ch, err
}

func (b *lateAnswers) Admit(ctx context.Context, a backend.Admission) (bool, []journal.Change, error) {
	ok, cs, err := b.Backend.Admit(ctx, a)
	b.first(&b.admitted)
	return ok, cs, err
}

func (b *lateAnswers) Now(ctx context.Context) (time.Time, error) {
	t, err := b.Backend.Now(ctx)
	b.first(&b.now)
	return t, err
}

func (b *lateAnswers) Settle(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error) {
	cs, err := b.Backend.Settle(ctx, l, s)
	if !b.over.Swap(true) {
		b.settled <- err
	}
	return cs, err
}

// errLateBody is what the late pass did instead of its give-back.
var errLateBody = errors.New("a body began under the late claim")

// lateBody is called by a body of the late pass: nothing need be waited for then.
func (b *lateAnswers) lateBody() {
	select {
	case b.settled <- errLateBody:
	default:
	}
}

func (b *lateAnswers) died() []int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Clone(b.reclaims)
}

// passNotices keeps what each pass told of itself, in order: its running notice
// and how it left.
type passNotices struct {
	mu      sync.Mutex
	passes  []string
	told    map[string][]string
	running func() // called on the first running notice, before it returns
}

func (n *passNotices) observe(o journal.Observed) {
	if o.Pass == "" || o.Status != journal.RunRunning && o.Left == "" {
		return
	}
	what := string(o.Left)
	if what == "" {
		what = string(o.Status)
	}
	n.mu.Lock()
	if n.told == nil {
		n.told = map[string][]string{}
	}
	if n.told[o.Pass] == nil {
		n.passes = append(n.passes, o.Pass)
	}
	n.told[o.Pass] = append(n.told[o.Pass], what)
	f := n.running
	n.running = nil
	n.mu.Unlock()
	if f != nil {
		f()
	}
}

func (n *passNotices) all() (out [][]string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, p := range n.passes {
		out = append(out, n.told[p])
	}
	return out
}

// Whatever answers late, and whether or not the goroutine that keeps the lease had
// its turn, the pass itself finds its lease over before the body begins, gives
// the run back, and the run ends once under the next claim. No worker died, so none is counted, however
// few MaxReclaims allows.
func TestALateClaimBeginsNoBody(t *testing.T) {
	const pastLease, pastFence = lateLease + time.Second, lateLease - 4*time.Second
	ran := []string{"running", "settled"}
	early := [][]string{ran} // the late pass told nobody of itself
	begun := [][]string{{"running", "gave back"}, ran}
	for _, c := range []struct {
		name  string
		after time.Duration
		set   func(b *lateAnswers, n *passNotices, late func())
		told  [][]string
	}{
		{"the claim's answer comes after the lease", pastLease, func(b *lateAnswers, _ *passNotices, late func()) { b.claimed = late }, early},
		{"the claim's answer comes after the fence, within the lease", pastFence, func(b *lateAnswers, _ *passNotices, late func()) { b.claimed = late }, early},
		{"the admission's answer comes late", pastLease, func(b *lateAnswers, _ *passNotices, late func()) { b.admitted = late }, early},
		{"an observer of the running notice takes long", pastLease, func(_ *lateAnswers, n *passNotices, late func()) { n.running = late }, begun},
		{"the clock the pass starts by answers late", pastLease, func(b *lateAnswers, n *passNotices, late func()) {
			n.running = func() { b.mu.Lock(); b.now = late; b.mu.Unlock() }
		}, begun},
	} {
		run := func(t *testing.T, clk func(*clock.Fake) clock.Clock) {
			r := newFakeRig(t)
			be, told := newLateAnswers(r.be), &passNotices{}
			c.set(be, told, func() { r.fk.Advance(c.after) })
			eng := engine.New(be, engine.Clock(clk(r.fk)), engine.Log(r.log), engine.Lease(lateLease), engine.MaxReclaims(1), engine.Observe(told.observe))
			var bodies []int32 // the claim each body began under
			fl := workflow.Define("late", func(workflow.Ctx, in) (int, error) {
				if bodies = append(bodies, be.took.Load()); be.took.Load() == 1 {
					be.lateBody()
				}
				return 1, nil
			})
			h, err := fl.Start(r.ctx, eng, in{})
			if err != nil {
				t.Fatal(err)
			}
			r.worker(eng, defs(fl), engine.Slots(1)) // no claim is sent while the late pass holds the run: it would be late too
			if err := recv(t, be.settled, "the first pass's give-back"); err != nil {
				t.Fatalf("the give-back: %v", err)
			}
			if _, err := h.Result(r.ctx); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(bodies, []int32{2}) {
				t.Errorf("bodies began under the claims %v, want one, under the second", bodies)
			}
			if got := be.died(); !slices.Equal(got, []int{0, 0}) {
				t.Errorf("the claims count %v dead workers, want none", got)
			}
			r.eventually("the end of every pass told", func() bool { // the late one's may come after the next pass's
				got := told.all()
				return len(got) >= len(c.told) && !slices.ContainsFunc(got, func(p []string) bool { return len(p) < 2 })
			})
			if got := told.all(); !slices.EqualFunc(got, c.told, slices.Equal[[]string]) {
				t.Errorf("the passes told %v, want %v", got, c.told)
			}
		}
		t.Run(c.name, func(t *testing.T) { run(t, func(fk *clock.Fake) clock.Clock { return unheard{fk, 0} }) })
		t.Run(c.name+", beside the keeper", func(t *testing.T) { run(t, func(fk *clock.Fake) clock.Clock { return fk }) })
	}
}

// A late claim of a run that was asked to cancel meanwhile ends it, and says so
// once: the give-back is the write that does it.
func TestALateClaimEndsACancelledRun(t *testing.T) {
	r := newFakeRig(t)
	be := newLateAnswers(r.be)
	var cancelled, bodies atomic.Int32
	eng := engine.New(be, engine.Clock(unheard{r.fk, 0}), engine.Log(r.log), engine.Lease(lateLease), engine.Observe(func(o journal.Observed) {
		if o.Status == journal.RunCancelled {
			cancelled.Add(1)
		}
	}))
	fl := workflow.Define("late", func(workflow.Ctx, in) (int, error) { bodies.Add(1); be.lateBody(); return 1, nil })
	h, err := fl.Start(r.ctx, eng, in{})
	if err != nil {
		t.Fatal(err)
	}
	be.claimed = func() {
		if err := eng.Cancel(r.ctx, h.Ref()); err != nil {
			t.Error(err)
		}
		r.fk.Advance(lateLease - time.Second) // the lease is not over: the cancel is a request
	}
	w := r.worker(eng, defs(fl))
	if err := recv(t, be.settled, "the late pass's give-back"); err != nil {
		t.Fatalf("the give-back: %v", err)
	}
	if _, err := h.Result(r.ctx); !errors.Is(err, workflow.ErrCancelled) {
		t.Fatalf("the run ended with %v, want it cancelled", err)
	}
	if err := w.Drain(r.ctx); err != nil { // the pass is over, its notices told
		t.Fatal(err)
	}
	if n, b := cancelled.Load(), bodies.Load(); n != 1 || b != 0 {
		t.Errorf("%d notices of the cancel and %d bodies, want 1 and 0", n, b)
	}
}

// The late answer comes when another worker runs the run already: the late pass
// begins nothing, and what it writes takes nothing away.
func TestALateClaimLeavesTheRunToItsNextHolder(t *testing.T) {
	for _, c := range []struct {
		name string
		set  func(b *lateAnswers, taken func())
	}{
		{"the claim's answer", func(b *lateAnswers, taken func()) { b.claimed = taken }},
		{"the admission's answer", func(b *lateAnswers, taken func()) { b.admitted = taken }},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newFakeRig(t)
			be := newLateAnswers(r.be)
			first := engine.New(be, engine.Clock(unheard{r.fk, 0}), engine.Log(r.log), engine.Lease(lateLease))
			second := r.engine(engine.Lease(lateLease))
			var late atomic.Int32
			began, answered, release := make(chan struct{}, 2), make(chan struct{}), make(chan struct{})
			lateFl := workflow.Define("late", func(workflow.Ctx, in) (int, error) { late.Add(1); return 1, nil })
			fl := workflow.Define("late", func(workflow.Ctx, in) (int, error) {
				began <- struct{}{}
				hold(t, release)
				return 2, nil
			})
			c.set(be, func() {
				r.fk.Advance(lateLease + time.Second)
				r.worker(second, defs(fl))
				recv(t, began, "the second worker's body")
				close(answered)
			})
			h, err := fl.Start(r.ctx, second, in{}) // it ends the run, so its Result is told at once
			if err != nil {
				t.Fatal(err)
			}
			w := r.worker(first, defs(lateFl))
			recv(t, answered, "the late answer")
			if err := w.Drain(r.ctx); err != nil { // the late pass is over
				t.Fatal(err)
			}
			if s := r.status(h.Ref()); s != journal.RunRunning || late.Load() != 0 {
				t.Errorf("after the late pass the run is %s, and %d late bodies began; want it running, and none", s, late.Load())
			}
			close(release)
			if got, err := h.Result(r.ctx); err != nil || got != 2 || len(began) != 0 {
				t.Errorf("the run answers %d, %v, with %d more bodies; want the second worker's 2, and none", got, err, len(began))
			}
		})
	}
}

// lateRenewal answers the first renewal well, but at a time after the fence.
type lateRenewal struct {
	*memory.Backend
	late  func()
	calls atomic.Int32
	again chan struct{} // the pass went on: it renews once more
}

func (b *lateRenewal) Renew(ctx context.Context, run workflow.RunID, l journal.Lease, d time.Duration) (bool, error) {
	cancel, err := b.Backend.Renew(ctx, run, l, d)
	switch b.calls.Add(1) {
	case 1:
		b.late()
	case 2:
		close(b.again)
	}
	return cancel, err
}

// A renewal that worked, but whose answer comes past the fence, ends the pass: the
// answer and the fence are ready together, and which of them the keeper sees first
// decides nothing. Here it sees the answer.
func TestALateRenewalStopsThePass(t *testing.T) {
	r := newFakeRig(t)
	be := &lateRenewal{Backend: r.be, late: func() { r.fk.Advance(lateLease/2 + time.Second) }, again: make(chan struct{})}
	eng := engine.New(be, engine.Clock(unheard{r.fk, lateLease / 2}), engine.Log(r.log), engine.Lease(lateLease)) // the fence's timer is not heard
	began, over := make(chan struct{}, 1), make(chan bool, 1)
	fl := workflow.Define("late-renewal", func(ctx workflow.Ctx, _ in) (int, error) {
		began <- struct{}{}
		select {
		case <-ctx.Done():
			over <- true
		case <-be.again:
			over <- false
		}
		return 1, ctx.Err()
	})
	r.worker(eng, defs(fl), engine.Slots(1))
	if _, err := fl.Start(r.ctx, eng, in{}); err != nil {
		t.Fatal(err)
	}
	recv(t, began, "the body")
	if err := r.fk.BlockUntil(r.ctx, 2); err != nil { // the worker's poll and the keeper's renewal
		t.Fatal(err)
	}
	r.fk.Advance(lateLease / 3) // the renewal is due; one more would be due at its late answer
	if !recv(t, over, "the pass to stop, or to renew again") {
		t.Fatal("the pass went on past its fence")
	}
}

// lateSave is lateAnswers whose saves may be answered late too, and which counts
// the saves and the admissions of the first pass.
type lateSave struct {
	*lateAnswers
	saved           func() // called once, after the save lateAt of all passes, or the first
	lateAt, puts    int
	saves, admitted int
	down            error // what the store's clock answers once, from the first claim on
}

func (b *lateSave) Put(ctx context.Context, run journal.RunID, l journal.Lease, recs ...journal.Record) error {
	err := b.lateAnswers.Put(ctx, run, l, recs...)
	if b.took.Load() == 1 {
		b.saves++
	}
	if b.puts++; b.puts >= b.lateAt && b.saved != nil {
		f := b.saved
		b.saved = nil
		f()
	}
	return err
}

func (b *lateSave) Admit(ctx context.Context, a backend.Admission) (bool, []journal.Change, error) {
	if b.took.Load() == 1 {
		b.admitted++
	}
	return b.lateAnswers.Admit(ctx, a)
}

func (b *lateSave) Now(ctx context.Context) (time.Time, error) {
	if b.down != nil && b.took.Load() == 1 {
		err := b.down
		b.down = nil
		b.over.Store(true) // this pass writes nothing: the run comes back at its lease's end
		return time.Time{}, err
	}
	return b.lateAnswers.Now(ctx)
}

// A call's action does not start once the lease ran out, though the body began in
// time: the save that it runs, or a Before hook, took too long. It runs once,
// under the next claim.
func TestALateSaveBeginsNoAction(t *testing.T) {
	for _, c := range []struct {
		name  string
		saves int // of the first pass
	}{{"the save is answered late, and taken back", 2}, {"a Before takes long", 0}} {
		t.Run(c.name, func(t *testing.T) {
			r := newFakeRig(t)
			be := &lateSave{lateAnswers: newLateAnswers(r.be)}
			late := func() { r.fk.Advance(lateLease + time.Second); be.over.Store(true) } // the next claim may take the run
			var hook workflow.Hooks
			if c.saves == 0 {
				before := late
				hook.Before = func(ctx context.Context, _ workflow.CallInfo) context.Context { be.first(&before); return ctx }
			} else {
				be.saved = late
			}
			eng := engine.New(be, engine.Clock(unheard{r.fk, 0}), engine.Log(r.log), engine.Lease(lateLease), engine.Hook(hook))
			var under []int32
			fl := workflow.Define("late-save", func(ctx workflow.Ctx, _ in) (int, error) {
				return workflow.Run(ctx, "charge", func(context.Context) (int, error) { under = append(under, be.took.Load()); return 1, nil })
			})
			h, err := fl.Start(r.ctx, eng, in{})
			if err != nil {
				t.Fatal(err)
			}
			r.worker(eng, defs(fl), engine.Slots(1))
			if _, err := h.Result(r.ctx); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(under, []int32{2}) || be.saves != c.saves {
				t.Errorf("the action ran under the claims %v after %d saves of the first pass, want once, under the second, after %d", under, be.saves, c.saves)
			}
		})
	}
}

// A call whose action a late save kept from starting has no trace of it: no try,
// no dead worker and no doubt are counted, so neither the call's Until nor
// MaxReclaims ends the run for an action that never ran. What an earlier try left
// stays.
func TestALateSaveLeavesNoTrace(t *testing.T) {
	declined := errors.New("the provider is busy")
	for _, c := range []struct {
		name   string
		retry  workflow.RetryPolicy
		fails  bool // the action's first try fails, and may have acted
		undo   bool // the action is a compensation, whose start the store sets
		late   int  // the save answered late, counted over all passes
		tries  int
		unsure bool
	}{
		{"a first try", workflow.RetryPolicy{Attempts: 1}, false, false, 1, 1, false},
		{"a policy whose Until passes meanwhile", workflow.RetryPolicy{Attempts: 3, Until: lateLease / 2}, false, false, 1, 1, false},
		{"a compensation whose Until passes meanwhile", workflow.RetryPolicy{Attempts: 3, Until: lateLease / 2}, false, true, 3, 1, false},
		{"a try after one that may have acted", workflow.RetryPolicy{Attempts: 2}, true, false, 3, 2, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newFakeRig(t)
			be := &lateSave{lateAnswers: newLateAnswers(r.be)}
			be.lateAt, be.saved = c.late, func() { r.fk.Advance(lateLease + time.Second); be.over.Store(true) }
			eng := engine.New(be, engine.Clock(unheard{r.fk, 0}), engine.Log(r.log), engine.Lease(lateLease), engine.MaxReclaims(1))
			ran, fails := 0, c.fails
			fl := workflow.Define("late-trace", func(ctx workflow.Ctx, _ in) (int, error) {
				if c.undo {
					if _, err := workflow.Run(ctx, "pay", func(context.Context) (int, error) { return 1, nil }); err != nil {
						return 0, err
					}
					ref, _ := workflow.LastCall(ctx)
					ctx = workflow.Compensating(ctx, ref)
				}
				return workflow.Run(ctx, "charge", func(context.Context) (int, error) {
					ran++
					if fails {
						fails = false
						return 0, declined
					}
					return 1, nil
				}, workflow.Retry(c.retry))
			})
			h, err := fl.Start(r.ctx, eng, in{})
			if err != nil {
				t.Fatal(err)
			}
			r.worker(eng, defs(fl), engine.Slots(1))
			if _, err := h.Result(r.ctx); err != nil {
				t.Fatal(err)
			}
			x, err := history.Read(r.ctx, eng.Backend(), h.Ref())
			if err != nil {
				t.Fatal(err)
			}
			rec := x.Records[len(x.Records)-1]
			if be.saved != nil {
				t.Error("no save was answered late: the case proves nothing")
			}
			if c.undo && rec.Started.IsZero() {
				t.Error("the compensation has no start after its real try, so its Until would never end it")
			}
			if ran != c.tries || rec.Tries != c.tries || rec.Reclaims != 0 || rec.Unsure != c.unsure {
				t.Errorf("the action ran %d times; the record has %d tries, %d dead workers, unsure %v; want %d, %d, 0, %v", ran, rec.Tries, rec.Reclaims, rec.Unsure, c.tries, c.tries, c.unsure)
			}
		})
	}
}

// A host that stops between the save and the action lets the action run, within
// its grace: the lease still holds, and what is saved as running is not left so.
func TestAStopAfterTheSaveLetsTheActionRun(t *testing.T) {
	r := newFakeRig(t)
	be := &lateSave{lateAnswers: newLateAnswers(r.be), lateAt: 1}
	ctx, stop := context.WithCancel(r.ctx)
	defer stop()
	be.saved = stop
	eng := engine.New(be, engine.Clock(r.fk), engine.Log(r.log), engine.Lease(lateLease))
	ran := 0
	fl := workflow.Define("stop-save", func(ctx workflow.Ctx, _ in) (int, error) {
		return workflow.Run(ctx, "charge", func(context.Context) (int, error) { ran++; return 1, nil })
	})
	h, err := fl.Start(r.ctx, eng, in{})
	if err != nil {
		t.Fatal(err)
	}
	w := eng.Worker(engine.Slots(1))
	if err := w.Register(fl); err != nil {
		t.Fatal(err)
	}
	if err := w.Start(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	x, err := history.Read(r.ctx, eng.Backend(), h.Ref())
	if err != nil {
		t.Fatal(err)
	}
	if ran != 1 || len(x.Records) != 1 || x.Records[0].Status != journal.StatusDone || x.Records[0].Reclaims != 0 {
		t.Errorf("the action ran %d times, and the records are %+v; want it run once and saved as done", ran, x.Records)
	}
}

// A run claimed late asks for no slot of its limit, and keeps its place before the
// runs that were due after it.
func TestALateClaimKeepsItsPlace(t *testing.T) {
	r := newFakeRig(t)
	be := &lateSave{lateAnswers: newLateAnswers(r.be)}
	be.claimed = func() { r.fk.Advance(lateLease + time.Second) }
	eng := engine.New(be, engine.Clock(unheard{r.fk, 0}), engine.Log(r.log), engine.Lease(lateLease))
	var got []string
	fl := workflow.Define("late-place", func(_ workflow.Ctx, v string) (int, error) { got = append(got, v); return 1, nil }).
		LimitBy(1, func(string) string { return "k" })
	var hs []workflow.Handle[int]
	for _, v := range []string{"first", "second"} {
		h, err := fl.Start(r.ctx, eng, v)
		if err != nil {
			t.Fatal(err)
		}
		hs = append(hs, h)
		r.fk.Advance(time.Second)
	}
	r.worker(eng, defs(fl), engine.Slots(1))
	for _, h := range hs {
		if _, err := h.Result(r.ctx); err != nil {
			t.Fatal(err)
		}
	}
	if !slices.Equal(got, []string{"first", "second"}) || be.admitted != 0 {
		t.Errorf("the runs ran in the order %v, and the late pass asked for %d slots; want the order of their starts, and none", got, be.admitted)
	}
}

// A late pass that cannot give its run back, because the store does not tell the
// time, says so: the run comes back when its lease ends.
func TestALateGiveBackThatFailsIsLogged(t *testing.T) {
	r := newFakeRig(t)
	be := &lateSave{lateAnswers: newLateAnswers(r.be)}
	be.claimed = func() { r.fk.Advance(lateLease + time.Second); be.down = errors.New("the store is down") }
	eng := engine.New(be, engine.Clock(unheard{r.fk, 0}), engine.Log(r.log), engine.Lease(lateLease))
	fl := workflow.Define("late-down", func(workflow.Ctx, in) (int, error) { return 1, nil })
	h, err := fl.Start(r.ctx, eng, in{})
	if err != nil {
		t.Fatal(err)
	}
	r.worker(eng, defs(fl), engine.Slots(1))
	if _, err := h.Result(r.ctx); err != nil {
		t.Fatal(err)
	}
	if log := r.log.String(); !strings.Contains(log, "give back failed") || !strings.Contains(log, "the store is down") {
		t.Errorf("the log does not say that the give-back failed:\n%s", log)
	}
}
