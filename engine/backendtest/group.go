package backendtest

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

var groupCases = []testCase{
	{"group/racing-ends-done-once", groupRacingEnds},
	{"group/report-each", groupReportEach},
	{"group/last-ended-before-done", groupEndedBeforeDone},
	{"group/ended-of-a-child-that-runs-again", groupEndedOfReset},
	{"group/take-back-before-done", groupTakeBack},
	{"group/take-back-after-done-refused", groupTakeBackClosed},
}

// item is one child's input; its N is its output.
type item struct{ N int }

// tally is what a parent reads from its group's Done.
type tally struct {
	Succeeded, Failed int
	Outs              []int
}

// groupRig is a backend on the real clock with workers of several engines
// on it, stopped when the case ends.
type groupRig struct {
	t    *testing.T
	ctx  context.Context
	be   backend.Backend
	eng  *engine.Engine
	news broadcast // tells of each notice
	seen sync.Map  // run id: the flow, for failed runs an Observer saw
	runs sync.Map  // run id: the flow, for every run an Observer saw
}

// newGroupRig starts one worker on each of so many engines, all over one
// backend.
func newGroupRig(t *testing.T, h Harness, engines int, defs ...workflow.Definition) *groupRig {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	r := &groupRig{t: t, ctx: ctx, be: h.New(t, clock.Real{})}
	var wg sync.WaitGroup
	t.Cleanup(func() { cancel(); wg.Wait() })
	obs := func(o journal.Observed) {
		r.runs.Store(o.Run, o.Flow)
		if o.Status == journal.RunFailed {
			r.seen.Store(o.Run, o.Flow)
		}
		r.news.tell()
	}
	for i := range engines {
		e := engine.New(r.be, engine.Poll(5*time.Millisecond), engine.Lease(2*time.Second), engine.Logger(nil), engine.Node("g"+strconv.Itoa(i)), engine.Observe(obs))
		if i == 0 {
			r.eng = e
		}
		w := e.Worker()
		if err := w.Register(defs...); err != nil {
			t.Fatal(err)
		}
		wg.Add(1)
		go func() { defer wg.Done(); _ = w.Start(ctx) }()
	}
	return r
}

// dones counts the group Done signals the parent's journal holds.
func (r *groupRig) dones(run workflow.RunID) int {
	r.t.Helper()
	s, err := r.be.Snapshot(r.ctx, run)
	if err != nil {
		r.t.Fatal(err)
	}
	n := 0
	for _, rec := range s.Records {
		if rec.Kind == journal.KindSignal && strings.HasPrefix(rec.ID, "~group/") {
			n++
		}
	}
	return n
}

// doneChildren counts the runs of flow that are done.
func (r *groupRig) doneChildren(flow string) int {
	n := 0
	r.runs.Range(func(k, v any) bool {
		if v != flow {
			return true
		}
		if row, err := r.eng.Get(r.ctx, workflow.RunRef{ID: k.(workflow.RunID)}); err == nil && row.Status == journal.RunDone {
			n++
		}
		return true
	})
	return n
}

// failedChild waits for a run of flow to fail and returns its id.
func (r *groupRig) failedChild(flow string) workflow.RunID {
	r.t.Helper()
	var id workflow.RunID
	r.until("a child to fail", func() bool {
		r.seen.Range(func(k, v any) bool {
			if v == flow {
				id = k.(workflow.RunID)
				return false
			}
			return true
		})
		return id != ""
	})
	return id
}

// until waits up to 20 seconds for cond, which the engines' notices tell of.
func (r *groupRig) until(what string, cond func() bool) {
	r.t.Helper()
	r.news.until(r.t, 20*time.Second, what, cond)
}

// spawner is a parent that spawns one child per item and returns how the
// group ended.
func spawner(name string, child workflow.Flow[item, int], opts ...workflow.SpawnOption) workflow.Flow[int, tally] {
	return workflow.Define(name, func(ctx workflow.Ctx, n int) (tally, error) {
		ins := make([]item, n)
		for i := range ins {
			ins[i] = item{N: i}
		}
		g, err := workflow.Spawn(ctx, "kids", child, ins, opts...)
		if err != nil {
			return tally{}, err
		}
		res, err := workflow.Wait(ctx, "all", g.Done())
		if err != nil {
			return tally{}, err
		}
		out := tally{Succeeded: res.Succeeded, Failed: res.Failed}
		for _, c := range res.Children {
			out.Outs = append(out.Outs, c.Out)
		}
		return out, nil
	})
}

// checkTally fails the case unless Done has the output of each of the n children
// at its place.
func checkTally(t *testing.T, got tally, n int) {
	t.Helper()
	if got.Succeeded != n || got.Failed != 0 || len(got.Outs) != n {
		t.Fatalf("group of %d ended %+v", n, got)
	}
	for i, o := range got.Outs {
		if o != i {
			t.Fatalf("child %d's place holds %d: %v", i, o, got.Outs)
		}
	}
}

// groupRacingEnds: many children end at once on several engines; no end is
// lost or counted twice, and Done is sent exactly once.
func groupRacingEnds(t *testing.T, h Harness) {
	const n = 60
	child := workflow.Define("grp-child", func(ctx workflow.Ctx, in item) (int, error) { return in.N, nil })
	parent := spawner("grp-race", child)
	r := newGroupRig(t, h, 4, parent, child)
	hd, err := parent.Start(r.ctx, r.eng, n)
	if err != nil {
		t.Fatal(err)
	}
	got, err := hd.Result(r.ctx)
	if err != nil {
		t.Fatal(err)
	}
	checkTally(t, got, n)
	if d := r.dones(hd.Ref().ID); d != 1 {
		t.Fatalf("the parent holds %d Done signals, want 1", d)
	}
}

// groupReportEach: with ReportEach every child's end is also its own Ended
// delivery, and Done still comes once.
func groupReportEach(t *testing.T, h Harness) {
	const n = 8
	child := workflow.Define("grp-each-child", func(ctx workflow.Ctx, in item) (int, error) { return in.N, nil })
	parent := workflow.Define("grp-each", func(ctx workflow.Ctx, _ int) (tally, error) {
		ins := make([]item, n)
		for i := range ins {
			ins[i] = item{N: i}
		}
		g, err := workflow.Spawn(ctx, "kids", child, ins, workflow.ReportEach())
		if err != nil {
			return tally{}, err
		}
		seen := map[int]bool{}
		for i := range n {
			c, err := workflow.Wait(ctx, "one-"+strconv.Itoa(i), g.Ended())
			if err != nil {
				return tally{}, err
			}
			if seen[c.Out] {
				return tally{}, errors.New("an Ended came twice for one child")
			}
			seen[c.Out] = true
		}
		res, err := workflow.Wait(ctx, "all", g.Done())
		out := tally{Succeeded: res.Succeeded, Failed: res.Failed}
		for _, c := range res.Children {
			out.Outs = append(out.Outs, c.Out)
		}
		return out, err
	})
	r := newGroupRig(t, h, 3, parent, child)
	hd, err := parent.Start(r.ctx, r.eng, 0)
	if err != nil {
		t.Fatal(err)
	}
	got, err := hd.Result(r.ctx)
	if err != nil {
		t.Fatal(err)
	}
	checkTally(t, got, n)
	if d := r.dones(hd.Ref().ID); d != 1 {
		t.Fatalf("the parent holds %d Done signals, want 1", d)
	}
}

// groupEndedBeforeDone: the Ended of the last child is kept before the group's Done, so a
// Select over both, also one that names Done first, has heard of every child by then.
func groupEndedBeforeDone(t *testing.T, h Harness) {
	const n = 6
	begin := workflow.NewSignal[int]("begin")
	child := workflow.Define("grp-order-child", func(ctx workflow.Ctx, in item) (int, error) {
		if in.N == 2 {
			return 0, errors.New("fails")
		}
		return in.N, nil
	})
	parent := workflow.Define("grp-order", func(ctx workflow.Ctx, _ int) (int, error) {
		ins := make([]item, n)
		for i := range ins {
			ins[i] = item{N: i}
		}
		g, err := workflow.Spawn(ctx, "kids", child, ins, workflow.ReportEach())
		if err != nil {
			return 0, err
		}
		if _, err := workflow.Wait(ctx, "begin", begin); err != nil {
			return 0, err
		}
		for heard, closed := 0, false; ; heard++ {
			if _, err := workflow.Select(ctx, "next",
				workflow.On(g.Done(), func(workflow.Ctx, workflow.GroupResult[int]) (int, error) { closed = true; return 0, nil }),
				workflow.On(g.Ended(), func(workflow.Ctx, workflow.ChildResult[int]) (int, error) { return 0, nil }),
			); err != nil || closed {
				return heard, err
			}
		}
	}, workflow.Accepts(begin))
	r := newGroupRig(t, h, 3, parent, child)
	hd, err := parent.Start(r.ctx, r.eng, 0)
	if err != nil {
		t.Fatal(err)
	}
	r.until("the group to close", func() bool { return r.dones(hd.Ref().ID) == 1 })
	s, err := r.be.Snapshot(r.ctx, hd.Ref().ID)
	if err != nil {
		t.Fatal(err)
	}
	var ended, done int64
	for _, rec := range s.Records {
		switch {
		case rec.Kind == journal.KindSignal && strings.HasPrefix(rec.ID, "~ended/"):
			ended = max(ended, rec.Seq)
		case rec.Kind == journal.KindSignal && strings.HasPrefix(rec.ID, "~group/"):
			done = rec.Seq
		}
	}
	if ended == 0 || ended >= done {
		t.Errorf("the last Ended has the place %d and Done %d, want it before Done", ended, done)
	}
	if err := workflow.Send(r.ctx, r.eng, hd.Ref(), begin, 1); err != nil {
		t.Fatal(err)
	}
	if heard, err := hd.Result(r.ctx); err != nil || heard != n {
		t.Errorf("Done came after %d of %d Ended, %v", heard, n, err)
	}
}

// groupEndedOfReset: Ended comes once for each child, however often the child runs. An
// Ended of a failure that the parent has not taken is withdrawn when the child is reset
// alone, and comes when it ends again. One that the parent took refuses that reset.
func groupEndedOfReset(t *testing.T, h Harness) {
	for name, took := range map[string]bool{"taken": true, "not taken": false} {
		t.Run(name, func(t *testing.T) {
			var failOnce atomic.Bool
			failOnce.Store(true)
			begin, other := workflow.NewSignal[int]("begin"), make(chan struct{})
			child := workflow.Define("grp-again-child", func(ctx workflow.Ctx, in item) (int, error) {
				if in.N == 0 {
					if failOnce.CompareAndSwap(true, false) {
						return 0, errors.New("the first run fails")
					}
					return in.N, nil
				}
				return workflow.Run(ctx, "gate", func(ctx context.Context) (int, error) {
					select {
					case <-other:
						return in.N, nil
					case <-ctx.Done():
						return 0, ctx.Err()
					}
				})
			})
			var heard atomic.Int32
			parent := workflow.Define("grp-again", func(ctx workflow.Ctx, _ int) (string, error) {
				g, err := workflow.Spawn(ctx, "kids", child, []item{{N: 0}, {N: 1}}, workflow.ReportEach())
				if err != nil {
					return "", err
				}
				if _, err := workflow.Wait(ctx, "begin", begin); err != nil {
					return "", err
				}
				said := ""
				for i := range 2 {
					c, err := workflow.Wait(ctx, "one", g.Ended())
					if err != nil {
						return "", err
					}
					heard.Store(int32(i + 1))
					said += strconv.Itoa(c.Index) + " " + string(c.Status) + ", "
				}
				res, err := workflow.Wait(ctx, "all", g.Done())
				return said + strconv.Itoa(res.Failed) + " failed", err
			}, workflow.Accepts(begin))
			r := newGroupRig(t, h, 3, parent, child)
			hd, err := parent.Start(r.ctx, r.eng, 0)
			if err != nil {
				t.Fatal(err)
			}
			start := func() {
				if err := workflow.Send(r.ctx, r.eng, hd.Ref(), begin, 1); err != nil {
					t.Fatal(err)
				}
			}
			failed := workflow.RunRef{Flow: "grp-again-child", ID: r.failedChild("grp-again-child")}
			if took {
				start()
				r.until("the parent to take the first Ended", func() bool {
					if heard.Load() != 1 { // asked first: a row read before it may be of the wait before
						return false
					}
					row, err := r.eng.Get(r.ctx, hd.Ref())
					return err == nil && row.Status == journal.RunWaiting
				})
			}
			err = r.eng.Reset(r.ctx, failed, journal.ResetRequest{From: journal.FromBody})
			if refused := errors.Is(err, workflow.ErrMisuse); refused != took || !refused && err != nil {
				t.Fatalf("the reset of the child alone: %v; want it refused: %v", err, took)
			}
			want := "0 failed, 1 done, 1 failed"
			if !took {
				want = "0 done, 1 done, 0 failed"
				r.until("the child to be done", func() bool { return r.doneChildren("grp-again-child") == 1 })
				start()
				r.until("the parent to take the first Ended", func() bool { return heard.Load() == 1 })
			}
			close(other)
			if got, err := hd.Result(r.ctx); err != nil || got != want {
				t.Errorf("the parent heard %q, %v; want %q", got, err, want)
			}
		})
	}
}

// groupTakeBack: a failed child is reset alone before its group closed. That
// takes its end back: the group does not close when the other child ends while
// the first runs again, and Done holds the end of its next run.
func groupTakeBack(t *testing.T, h Harness) {
	var failOnce atomic.Bool
	failOnce.Store(true)
	gates := []chan struct{}{make(chan struct{}), make(chan struct{})}
	child := workflow.Define("grp-tb-child", func(ctx workflow.Ctx, in item) (int, error) {
		if in.N == 0 && failOnce.CompareAndSwap(true, false) {
			return 0, errors.New("the first run fails")
		}
		return workflow.Run(ctx, "gate", func(ctx context.Context) (int, error) {
			select {
			case <-gates[in.N]:
				return in.N, nil
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		})
	})
	parent := spawner("grp-tb", child)
	r := newGroupRig(t, h, 3, parent, child)
	hd, err := parent.Start(r.ctx, r.eng, 2)
	if err != nil {
		t.Fatal(err)
	}
	failed := r.failedChild("grp-tb-child")
	waits := func() bool {
		row, err := r.eng.Get(r.ctx, hd.Ref())
		return err == nil && row.Status == journal.RunWaiting
	}
	if err := r.eng.Reset(r.ctx, workflow.RunRef{Flow: "grp-tb-child", ID: failed}, journal.ResetRequest{From: journal.FromBody}); err != nil {
		t.Fatalf("reset of a failed child before Done: %v", err)
	}
	r.until("the parent to wait", waits) // its first pass may still run, also during the reset
	close(gates[1])                      // the other child ends while the reset one runs again
	// the write that ends a child wakes the parent whose group it closes: from
	// here on the parent waits, or it never will again
	r.until("the other child to end", func() bool { return r.doneChildren("grp-tb-child") == 1 })
	if row, err := r.eng.Get(r.ctx, hd.Ref()); err != nil || row.Status != journal.RunWaiting {
		t.Fatalf("the parent is %s (%v) while a child it waits for runs again, want waiting: the withdrawn end closed the group", row.Status, err)
	}
	close(gates[0])
	got, err := hd.Result(r.ctx)
	if err != nil {
		t.Fatal(err)
	}
	checkTally(t, got, 2)
}

// groupTakeBackClosed: a group of one closes on the failed end of its child. The
// parent has read it then, so a reset of the child alone is refused as long as
// the parent lives.
func groupTakeBackClosed(t *testing.T, h Harness) {
	child := workflow.Define("grp-tbc-child", func(ctx workflow.Ctx, in item) (int, error) { return 0, errors.New("fails") })
	hold := workflow.NewSignal[int]("hold")
	var took atomic.Int32
	parent := workflow.Define("grp-tbc", func(ctx workflow.Ctx, _ int) (int, error) {
		g, err := workflow.Spawn(ctx, "kids", child, []item{{N: 0}})
		if err != nil {
			return 0, err
		}
		res, err := workflow.Wait(ctx, "all", g.Done())
		if err != nil {
			return 0, err
		}
		took.Store(int32(res.Failed + 10*res.Succeeded))
		return workflow.Wait(ctx, "hold", hold)
	}, workflow.Accepts(hold))
	r := newGroupRig(t, h, 1, parent, child)
	if _, err := parent.Start(r.ctx, r.eng, 0); err != nil {
		t.Fatal(err)
	}
	r.until("the parent to take Done", func() bool { return took.Load() != 0 })
	if got := took.Load(); got != 1 {
		t.Fatalf("Done counted %d (failed + 10*succeeded), want one failed child", got)
	}
	failed := r.failedChild("grp-tbc-child")
	err := r.eng.Reset(r.ctx, workflow.RunRef{Flow: "grp-tbc-child", ID: failed}, journal.ResetRequest{From: journal.FromBody})
	if !errors.Is(err, workflow.ErrMisuse) {
		t.Fatalf("reset of a child whose end its group's Done took: %v, want ErrMisuse", err)
	}
}
