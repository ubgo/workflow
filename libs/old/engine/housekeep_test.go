package engine_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// With a Retention the worker loop prunes the final runs older than it, every few
// minutes on the engine's clock; with none, nothing is pruned.
func TestRetentionPrunes(t *testing.T) {
	for _, keep := range []bool{false, true} {
		var opts []engine.Option
		if keep {
			opts = append(opts, engine.Retention(time.Hour))
		}
		r := newFakeRig(t, opts...)
		var n atomic.Int32
		fl := plain("kept", &n)
		r.worker(r.eng, defs(fl))
		h, err := fl.Start(r.ctx, r.eng, in{ID: "a"})
		if err != nil {
			t.Fatal(err)
		}
		r.idle(r.eng)
		r.advance(30 * time.Minute)
		if _, err := r.eng.Get(r.ctx, h.Ref()); err != nil {
			t.Fatalf("retention %v: a run younger than the retention is gone: %v", keep, err)
		}
		for range 9 { // 45 more minutes, a housekeeping round every five
			r.advance(5 * time.Minute)
		}
		_, err = r.eng.Get(r.ctx, h.Ref())
		if keep && err == nil {
			t.Fatal("a run older than the retention was not pruned")
		}
		if !keep && err != nil {
			t.Fatalf("no retention, yet the run is gone: %v", err)
		}
	}
}

// A worker refuses to start with a retention its backend cannot prune.
func TestRetentionNeedsPrune(t *testing.T) {
	r := newFakeRig(t)
	eng := engine.New(noPrune{memory.New(memory.WithClock(r.fk))}, engine.Clock(r.fk), engine.Retention(time.Hour))
	var n atomic.Int32
	w := eng.Worker()
	if err := w.Register(plain("p", &n)); err != nil {
		t.Fatal(err)
	}
	if err := w.Start(r.ctx); !errors.Is(err, workflow.ErrUnsupported) {
		t.Fatalf("start with retention and no Pruner: %v, want ErrUnsupported", err)
	}
}

// A due run that no live worker serves is reported while the worker runs, not only
// at its start: once when it has waited UnservedAfter, and once when none is left,
// here because it was cancelled.
func TestUnservedReportedWhileRunning(t *testing.T) {
	r := newFakeRig(t)
	var n atomic.Int32
	r.worker(r.eng, defs(plain("served", &n)), engine.UnservedAfter(time.Minute))
	h, err := plain("ghost", &n).Start(r.ctx, r.eng, in{ID: "g"})
	if err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	const msg = "unserved runs: due and no live worker serves their version"
	if strings.Contains(r.log.String(), msg) {
		t.Fatal("reported before it waited UnservedAfter")
	}
	r.advance(5 * time.Minute)
	if c := strings.Count(r.log.String(), msg); c != 1 {
		t.Fatalf("unserved reports after the first round: %d, want 1\n%s", c, r.log.String())
	}
	r.advance(5 * time.Minute)
	if c := strings.Count(r.log.String(), msg); c != 1 {
		t.Fatalf("unserved reports after the second round: %d, want 1 (once on crossing)", c)
	}
	if err := r.eng.Cancel(r.ctx, h.Ref()); err != nil {
		t.Fatal(err)
	}
	r.advance(5 * time.Minute)
	r.advance(5 * time.Minute)
	if c := strings.Count(r.log.String(), "unserved runs cleared"); c != 1 {
		t.Fatalf("%d reports that the unserved runs cleared, want 1\n%s", c, r.log.String())
	}
}

// The line about unserved runs counts those that wait for a worker, at the
// start of a worker and on its round: a failed run waits for a person.
func TestUnservedLineLeavesOutFailedRuns(t *testing.T) {
	r := newFakeRig(t)
	ghost := workflow.Define("ghost", func(workflow.Ctx, in) (out, error) { return out{}, nil })
	for range 3 {
		if _, err := ghost.Start(r.ctx, r.eng, in{ID: "g"}); err != nil {
			t.Fatal(err)
		}
	}
	cs, _, err := r.be.Claim(r.ctx, backend.ClaimRequest{Node: "n", Max: 1, Lease: time.Minute, LiveWithin: time.Second,
		Flows: map[string]backend.ServedFlow{"ghost": {Versions: []backend.ServedVersion{{Version: 1}}}}})
	if err != nil || len(cs) != 1 {
		t.Fatalf("claimed %d: %v", len(cs), err)
	}
	if _, err := r.be.Settle(r.ctx, cs[0].Lease, journal.Settlement{Run: cs[0].Row.ID, Status: journal.RunFailed}); err != nil {
		t.Fatal(err)
	}
	r.fk.Advance(10 * time.Minute)
	r.worker(r.eng, defs(plain("served", new(atomic.Int32))))
	r.idle(r.eng)
	r.advance(5 * time.Minute)
	lines := 0
	for _, l := range strings.Split(r.log.String(), "\n") {
		if !strings.Contains(l, "unserved runs: due") {
			continue
		}
		lines++
		if !strings.Contains(l, `"runs":2,`) || !strings.Contains(l, `"metric":"workflow.runs.unserved"`) {
			t.Errorf("the line is %s, want 2 runs and the metric's name", l)
		}
	}
	if lines != 2 {
		t.Errorf("%d lines, want one at the start and one on the round\n%s", lines, r.log.String())
	}
}

// slowPrune is a backend whose Prune takes until it is let go or its ctx ends, as
// one with a long backlog on a busy database does.
type slowPrune struct {
	*looks
	entered chan struct{} // gets one value for each Prune
	release chan struct{}
	inside  atomic.Int32
	left    chan int32    // the worker takes itself off the list of nodes: how many Prunes were under way
	gone    chan struct{} // closed then
}

func (s *slowPrune) Prune(ctx context.Context, _ backend.PruneRequest) (int, error) {
	s.inside.Add(1)
	defer s.inside.Add(-1)
	s.entered <- struct{}{}
	select {
	case <-ctx.Done():
		select { // it ends a little later, as a call to a database does: a worker that does not wait leaves meanwhile
		case <-s.gone:
		case <-time.After(tooSoon):
		}
		return 0, ctx.Err()
	case <-s.release:
		return 0, nil
	}
}

// tooSoon is how long a test looks for what must not happen yet.
const tooSoon = 50 * time.Millisecond

func (s *slowPrune) Leave(ctx context.Context, node string) error {
	s.left <- s.inside.Load()
	close(s.gone)
	return s.looks.Leave(ctx, node)
}

// pruning starts a worker whose first round is under way, in its Prune.
func pruning(t *testing.T, fl workflow.Definition) (*rig, *slowPrune, *engine.Worker) {
	r := newFakeRig(t)
	be := &slowPrune{looks: &looks{Backend: r.be}, entered: make(chan struct{}, 100), release: make(chan struct{}), left: make(chan int32, 1), gone: make(chan struct{})}
	r.eng = r.engineOn(be, engine.Retention(time.Hour))
	w := r.worker(r.eng, defs(fl))
	r.idle(r.eng)
	r.fk.Advance(time.Minute) // the first round comes within a minute
	select {
	case <-be.entered:
	case <-r.ctx.Done():
		t.Fatal("no prune began")
	}
	return r, be, w
}

// A run that is due while the worker prunes is claimed at once: the worker has free
// slots. A second round does not begin beside the first one, and Idle waits for it.
func TestASlowPruneHoldsUpNoClaim(t *testing.T) {
	fl := plain("while-pruning", new(atomic.Int32))
	r, be, _ := pruning(t, fl)
	h, err := fl.Start(r.ctx, r.eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	r.eventually("a due run to end while the worker prunes", func() bool { return r.status(h.Ref()) == journal.RunDone })
	r.fk.Advance(10 * time.Minute) // the next round is due
	if h, err = fl.Start(r.ctx, r.eng, in{ID: "b"}); err != nil {
		t.Fatal(err)
	}
	r.eventually("the loop to look once more", func() bool { return r.status(h.Ref()) == journal.RunDone })
	if n := be.inside.Load(); n != 1 || len(be.entered) != 0 {
		t.Errorf("%d prunes at one time and %d more begun, want the first alone", n, len(be.entered))
	}
	looks := be.begun.Load()
	inside := make(chan int32, 1) // the prunes under way when Idle returned
	go func() {
		_ = r.eng.Idle(r.ctx) // an error comes with the end of the test, and with a prune under way
		inside <- be.inside.Load()
	}()
	r.eventually("the look that Idle asks for", func() bool { return be.begun.Load() > looks })
	select {
	case n := <-inside:
		t.Errorf("Idle returned with %d prunes under way", n)
	case <-time.After(tooSoon):
		close(be.release)
		if n := <-inside; n != 0 {
			t.Errorf("Idle returned with %d prunes under way", n)
		}
	}
}

// A worker that is told to stop ends its round before it takes itself off the list
// of nodes: Start returns with nothing of the worker left behind.
func TestAStoppedWorkerEndsItsPruneFirst(t *testing.T) {
	r, be, w := pruning(t, plain("stopped-pruning", new(atomic.Int32)))
	if err := w.Drain(r.ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case n := <-be.left:
		if n != 0 {
			t.Error("the worker left while its round was under way")
		}
	case <-r.ctx.Done():
		t.Error("the worker did not leave")
	}
}

// A claim that only ended runs is followed by the next one at once: there may be
// more of them, and a parent that one of them woke.
func TestAClaimThatEndedRunsIsFollowedByAnother(t *testing.T) {
	r := newFakeRig(t)
	var claims atomic.Int32
	r.eng = r.engineOn(&hooked{Backend: r.be, claim: func(context.Context, backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
		if claims.Add(1) <= 3 {
			return nil, []journal.Change{{Run: "gone", Flow: "f", Status: journal.RunFailed}}, nil
		}
		return nil, nil, nil
	}})
	r.worker(r.eng, defs(plain("f", new(atomic.Int32)))) // the clock stands still, so no poll comes
	r.eventually("a fourth claim", func() bool { return claims.Load() >= 4 })
}

// backlog is a backend with a number of runs that the retention may delete.
type backlog struct {
	*looks
	down  atomic.Bool // Prune fails
	left  atomic.Int64
	calls atomic.Int64
}

func (b *backlog) Prune(_ context.Context, req backend.PruneRequest) (int, error) {
	if b.calls.Add(1); b.down.Load() {
		return 0, errors.New("the disk is full")
	}
	n := min(b.left.Load(), int64(req.N))
	b.left.Add(-n)
	return int(n), nil
}

// withBacklog starts a worker over so many old runs, and lets its first round end.
func withBacklog(t *testing.T, old int64) (*rig, *backlog) {
	t.Helper()
	r := newFakeRig(t)
	be := &backlog{looks: &looks{Backend: r.be}}
	be.left.Store(old)
	r.eng = r.engineOn(be, engine.Retention(time.Hour))
	r.worker(r.eng, defs(plain("any", new(atomic.Int32))))
	r.idle(r.eng)
	r.advance(time.Minute) // the first round comes within a minute
	if n := be.calls.Load(); n != 20 {
		t.Fatalf("setting: the first round made %d calls, want its bound of 20", n)
	}
	return r, be
}

// A round that ends at its bound of calls, with runs left to delete, is followed by one
// after some seconds: with one in five minutes a worker would delete 33 runs a second at
// most, and it finishes far more. Once all are gone it asks every five minutes again.
func TestABacklogOfOldRunsIsPrunedOn(t *testing.T) {
	r, be := withBacklog(t, 25_000)
	for range 2 {
		r.advance(10 * time.Second)
	}
	if n := be.left.Load(); n != 0 {
		t.Fatalf("%d old runs are still there 20 seconds after a round that ended at its bound", n)
	}
	calls := be.calls.Load()
	for range 6 {
		r.advance(10 * time.Second)
	}
	if n := be.calls.Load() - calls; n > 1 {
		t.Errorf("%d more calls in the minute after the last run was deleted, want 1 at most", n)
	}
	r.logged("in the end", "the prune is behind", 0)
}

// A worker that cannot keep up with the old runs says so, once, and says when that is
// over.
func TestAPruneThatStaysBehindIsTold(t *testing.T) {
	const behind, over = "the prune is behind", "the prune caught up"
	r, be := withBacklog(t, 1<<40)
	for range 4 {
		r.advance(time.Minute)
	}
	r.logged("after four minutes", behind, 0)
	for range 10 {
		r.advance(time.Minute)
	}
	r.logged("after fourteen minutes", behind, 1)
	r.logged("after fourteen minutes", over, 0)
	be.down.Store(true)
	for range 6 {
		r.advance(time.Minute)
	}
	r.logged("while the prune fails", "prune failed", 2) // one ends the row, then every five minutes
	r.logged("while the prune fails", over, 0)
	be.down.Store(false)
	be.left.Store(3)
	for range 5 {
		r.advance(time.Minute)
	}
	r.logged("once all is deleted", behind, 1)
	r.logged("once all is deleted", over, 1)
}

// cutPrune deletes one full chunk in each round, and then takes the rest of the round's
// time, in which the clock goes on by half a minute.
type cutPrune struct {
	*looks
	r     *rig
	calls atomic.Int64
}

func (c *cutPrune) Prune(ctx context.Context, req backend.PruneRequest) (int, error) {
	if c.calls.Add(1)%2 == 1 {
		return req.N, nil
	}
	c.r.fk.Advance(30 * time.Second)
	<-ctx.Done()
	return 0, ctx.Err()
}

// A prune that ran out of time after it had deleted some goes on soon, but not before as
// long a pause as it took: a slow database has other work too.
func TestAPruneCutOffByItsTimeGoesOn(t *testing.T) {
	r := newFakeRig(t)
	be := &cutPrune{looks: &looks{Backend: r.be}, r: r}
	r.eng = r.engineOn(be, engine.Retention(time.Hour), engine.Lease(200*time.Millisecond))
	r.worker(r.eng, defs(plain("any", new(atomic.Int32))))
	r.idle(r.eng)
	r.advance(time.Minute) // the first round comes within a minute
	calls := func(when string, want int64) {
		t.Helper()
		if n := be.calls.Load(); n != want {
			t.Fatalf("%s: %d calls, want %d\n%s", when, n, want, r.log.String())
		}
	}
	calls("after the first round", 2)
	r.advance(15 * time.Second)
	calls("before the pause is over", 2)
	r.advance(20 * time.Second)
	calls("after it", 4)
	r.logged("in the end", "prune failed", 0)
}
