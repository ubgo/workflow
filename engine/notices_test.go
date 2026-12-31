package engine_test

import (
	"context"
	"slices"
	"sync"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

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

// passNotices keeps what each pass told of itself, in order: its running notice
// and how it left.
type passNotices struct {
	mu      sync.Mutex
	passes  []string
	told    map[string][]string
	running func() // called on the first running notice, before it returns
}

func (n *passNotices) observe(o journal.Observed) {
	defer changed() // after the unlock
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

// notices records what the observers get.
type notices struct {
	mu  sync.Mutex
	got []journal.Observed
}

func (n *notices) observe(o journal.Observed) {
	defer changed() // after the unlock
	n.mu.Lock()
	defer n.mu.Unlock()
	n.got = append(n.got, o)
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

// passLog keeps every notice an Observer got, per run, in order, and every
// CallInfo the hooks were given.
type passLog struct {
	mu    sync.Mutex
	by    map[workflow.RunID][]journal.Observed
	calls []journal.CallInfo
	bad   func(o journal.Observed) // set: called first, may panic
}

func newPassLog() *passLog { return &passLog{by: map[workflow.RunID][]journal.Observed{}} }

func (l *passLog) observe(o journal.Observed) {
	defer changed()
	l.mu.Lock()
	l.by[o.Run] = append(l.by[o.Run], o)
	bad := l.bad
	l.mu.Unlock()
	if bad != nil && (o.Status != "" || o.Left != "") {
		bad(o)
	}
}

// hooks keep every CallInfo a Before and an After got.
func (l *passLog) hooks() workflow.Hooks {
	keep := func(c journal.CallInfo) {
		l.mu.Lock()
		defer l.mu.Unlock()
		l.calls = append(l.calls, c)
	}
	return workflow.Hooks{
		Before: func(ctx context.Context, c journal.CallInfo) context.Context { keep(c); return ctx },
		After:  func(_ context.Context, c journal.CallInfo, _ journal.CallResult) { keep(c) },
	}
}

// passEnd is what one pass end said: why it left and, when settled, the status.
type passEnd struct {
	left   journal.PassLeft
	status journal.RunStatus
}

// passBook follows the passes of one run while ends reads its notices.
type passBook struct {
	run   workflow.RunID
	open  map[string]bool           // a pass id whose running notice came and whose end has not
	owner map[string]workflow.RunID // every pass id seen, and its run
}

// ends checks the rule per pass id (a pass's running notice comes first, its
// records and its end follow, and exactly one notice has Left; two passes of
// one run may overlap; a notice without a pass id is never a pass's) and that
// every hook call names a pass of its run, and returns every end seen.
func (l *passLog) ends(t *testing.T) []passEnd {
	t.Helper()
	var all []passEnd
	for _, e := range l.byPass(t) {
		all = append(all, e)
	}
	return all
}

// byPass checks the rule as ends does and returns each pass's end by its id.
func (l *passLog) byPass(t *testing.T) map[string]passEnd {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	all := map[string]passEnd{}
	owner := map[string]workflow.RunID{}
	for run, seen := range l.by {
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
	for _, c := range l.calls {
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

// saw waits until an end like want has been told.
func (l *passLog) saw(r *rig, want passEnd) {
	r.t.Helper()
	r.eventually("a pass that ended "+string(want.left)+" "+string(want.status), func() bool {
		l.mu.Lock()
		defer l.mu.Unlock()
		for _, seen := range l.by {
			for _, o := range seen {
				if o.Left == want.left && (want.status == "" || o.Status == want.status) {
					return true
				}
			}
		}
		return false
	})
}

// ended reports whether an end like want has been told.
func (l *passLog) ended(want passEnd) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, seen := range l.by {
		for _, o := range seen {
			if o.Left == want.left && (want.status == "" || o.Status == want.status) {
				return true
			}
		}
	}
	return false
}

// passesOf returns the ids of the one run's two passes in the order they
// started, and checks that each sent a record under its own id.
func (l *passLog) passesOf(t *testing.T) (a, b string) {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.by) != 1 {
		t.Fatalf("%d runs seen, want 1", len(l.by))
	}
	var ids []string
	records := map[string]int{}
	for _, seen := range l.by {
		for _, o := range seen {
			switch {
			case o.Status == journal.RunRunning:
				ids = append(ids, o.Pass)
			case o.Status == "" && o.Left == "":
				records[o.Pass]++
			}
		}
	}
	if len(ids) != 2 || ids[0] == ids[1] || ids[0] == "" {
		t.Fatalf("pass ids %q, want two different ones", ids)
	}
	for _, id := range ids {
		if records[id] == 0 {
			t.Errorf("pass %s sent no record under its own id (records by pass: %v)", id, records)
		}
	}
	return ids[0], ids[1]
}

// hooksOf checks that A's try and B's try of the call each named their own
// pass, in a Before and an After.
func (l *passLog) hooksOf(t *testing.T, a, b string) {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	by := map[string]int{}
	for _, c := range l.calls {
		by[c.Pass]++
	}
	if by[a] != 2 || by[b] != 2 || len(by) != 2 {
		t.Fatalf("hook calls by pass %v, want a Before and an After for A (%s) and for B (%s)", by, a, b)
	}
}
