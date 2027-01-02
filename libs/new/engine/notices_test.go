package engine_test

import (
	"context"
	"slices"
	"sync"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// notices records what an engine tells: every notice its observers get, and
// every CallInfo its hooks are given.
type notices struct {
	mu    sync.Mutex
	got   []journal.Observed
	calls []journal.CallInfo

	after func(o journal.Observed) // called once a notice is kept, before the engine goes on: it may panic or take long; nil: nothing
}

func (n *notices) observe(o journal.Observed) {
	defer changed() // after the unlock
	n.mu.Lock()
	n.got = append(n.got, o)
	n.mu.Unlock()
	if n.after != nil {
		n.after(o)
	}
}

// hooks keep every CallInfo a Before and an After got.
func (n *notices) hooks() workflow.Hooks {
	keep := func(c journal.CallInfo) {
		n.mu.Lock()
		defer n.mu.Unlock()
		n.calls = append(n.calls, c)
	}
	return workflow.Hooks{
		Before: func(ctx context.Context, c journal.CallInfo) context.Context { keep(c); return ctx },
		After:  func(_ context.Context, c journal.CallInfo, _ journal.CallResult) { keep(c) },
	}
}

// all are the notices so far, in order.
func (n *notices) all() []journal.Observed {
	n.mu.Lock()
	defer n.mu.Unlock()
	return slices.Clone(n.got)
}

// count is how many notices of run had status.
func (n *notices) count(run workflow.RunID, s workflow.RunStatus) int {
	n.mu.Lock()
	defer n.mu.Unlock()
	c := 0
	for _, o := range n.got {
		if o.Run == run && o.Status == s {
			c++
		}
	}
	return c
}

func (n *notices) first(run workflow.RunID, s workflow.RunStatus) journal.Observed {
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, o := range n.got {
		if o.Run == run && o.Status == s {
			return o
		}
	}
	return journal.Observed{}
}

// statuses are the statuses a run's notices named, in order.
func (n *notices) statuses(run workflow.RunID) []workflow.RunStatus {
	n.mu.Lock()
	defer n.mu.Unlock()
	var out []workflow.RunStatus
	for _, o := range n.got {
		if o.Run == run && o.Status != "" {
			out = append(out, o.Status)
		}
	}
	return out
}

// want waits until as many statuses were told of a run as these, and checks
// that each was told once, in this order. A status that hands the run to the
// next pass is told by whoever wrote it, who may be slower than that pass, so
// those may come at any place.
func (n *notices) want(r *rig, run workflow.RunID, want ...workflow.RunStatus) {
	r.t.Helper()
	r.eventually("the last notice", func() bool { return len(n.statuses(run)) >= len(want) })
	r.idle(r.eng)
	split := func(all []workflow.RunStatus) (own, handed []workflow.RunStatus) {
		for _, s := range all {
			if s == journal.RunCreated || s == journal.RunQueued || s == journal.RunContinued {
				handed = append(handed, s)
			} else {
				own = append(own, s)
			}
		}
		slices.Sort(handed)
		return own, handed
	}
	got := n.statuses(run)
	own, handed := split(got)
	wantOwn, wantHanded := split(want)
	if !slices.Equal(own, wantOwn) || !slices.Equal(handed, wantHanded) {
		r.t.Errorf("notices of run %s: %v, want %v", run, got, want)
	}
}

// told is what each pass told of itself, its running notice and how it left, in
// the order the passes began.
func (n *notices) told() (out [][]string) {
	at := map[string]int{} // where in out a pass is
	for _, o := range n.all() {
		if o.Pass == "" || o.Status != journal.RunRunning && o.Left == "" {
			continue
		}
		i, seen := at[o.Pass]
		if !seen {
			i, at[o.Pass] = len(out), len(out)
			out = append(out, nil)
		}
		what := string(o.Left)
		if what == "" {
			what = string(o.Status)
		}
		out[i] = append(out[i], what)
	}
	return out
}

// passEnd is what one pass end said: why it left and, when settled, the status.
type passEnd struct {
	left   journal.PassLeft
	status journal.RunStatus
}

// ended reports whether an end like want has been told: any status when want has
// none.
func (n *notices) ended(want passEnd) bool {
	return slices.ContainsFunc(n.all(), func(o journal.Observed) bool {
		return o.Left == want.left && (want.status == "" || o.Status == want.status)
	})
}

// saw waits until an end like want has been told.
func (n *notices) saw(r *rig, want passEnd) {
	r.t.Helper()
	r.eventually("a pass that ended "+string(want.left)+" "+string(want.status), func() bool { return n.ended(want) })
}

// passBook follows the passes of one run while byPass reads its notices.
type passBook struct {
	run   workflow.RunID
	open  map[string]bool           // a pass id whose running notice came and whose end has not
	owner map[string]workflow.RunID // every pass id seen, and its run
}

// byPass returns each pass's end by its id, and checks the rule of the notices: a
// pass's running notice comes first, its records and its end follow, and exactly
// one notice has Left. Two passes of one run may overlap, a notice without a pass
// id is never a pass's, and every hook call names a pass of its run.
func (n *notices) byPass(t *testing.T) map[string]passEnd {
	t.Helper()
	byRun := map[workflow.RunID][]journal.Observed{}
	for _, o := range n.all() {
		byRun[o.Run] = append(byRun[o.Run], o)
	}
	all := map[string]passEnd{}
	owner := map[string]workflow.RunID{}
	for run, seen := range byRun {
		b := passBook{run: run, open: map[string]bool{}, owner: owner}
		for i, o := range seen {
			if e, ok := b.see(t, i, o); ok {
				all[o.Pass] = e
			}
		}
		for id := range b.open {
			t.Errorf("run %s: pass %s started and never ended: %v", run, id, seen)
		}
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, c := range n.calls {
		if run, ok := owner[c.Pass]; !ok || run != c.Run {
			t.Errorf("hook call %s of run %s names pass %q, not a pass of that run", c.Key, c.Run, c.Pass)
		}
	}
	return all
}

// see checks one notice against the passes seen so far and returns the end
// it tells, if any.
func (b passBook) see(t *testing.T, i int, o journal.Observed) (passEnd, bool) {
	t.Helper()
	record := o.Status == "" && o.Left == ""
	switch {
	case o.Pass == "":
		if record || o.Left != "" || o.Status == journal.RunRunning {
			t.Errorf("run %s notice %d: a pass notice without a pass id: %+v", b.run, i, o)
		}
	case o.Left != "" && o.Status == journal.RunRunning:
		t.Errorf("run %s notice %d: a running notice says it left (%s)", b.run, i, o.Left)
	case o.Status == journal.RunRunning:
		if _, seen := b.owner[o.Pass]; seen {
			t.Errorf("run %s notice %d: pass id %s started again (or on another run)", b.run, i, o.Pass)
		}
		b.owner[o.Pass], b.open[o.Pass] = b.run, true
	case !b.open[o.Pass]:
		t.Errorf("run %s notice %d: pass %s sent %+v outside its running notice and its end", b.run, i, o.Pass, o)
	case o.Left != "":
		delete(b.open, o.Pass)
		e := passEnd{left: o.Left}
		if o.Left == journal.PassSettled {
			e.status = o.Status
		} else if o.Status != "" {
			t.Errorf("run %s notice %d: an end that settled nothing has status %s", b.run, i, o.Status)
		}
		return e, true
	}
	return passEnd{}, false
}
