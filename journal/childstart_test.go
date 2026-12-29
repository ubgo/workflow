package journal

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"
)

// apartTable is a table that keeps group ends apart from the parent.
type apartTable struct {
	*memTable
	groups map[string]map[int]GroupChildEnd
	size   map[string]int
	closed map[string]bool
}

func (a *apartTable) Update(_ context.Context, fn func(Tx) error) error { return fn(a) }

func (a *apartTable) OpenGroup(p RunID, g string, size int) error {
	if k := string(p) + g; a.groups[k] == nil {
		a.groups[k], a.size[k] = map[int]GroupChildEnd{}, size
	}
	return nil
}

func (a *apartTable) EndChild(p RunID, g string, e GroupChildEnd) (bool, error) {
	k := string(p) + g
	if a.groups[k] == nil {
		return false, ErrNotFound
	}
	if had, ok := a.groups[k][e.Index]; a.closed[k] || ok && had.From == e.From {
		return false, nil
	}
	a.groups[k][e.Index] = e
	a.closed[k] = len(a.groups[k]) == a.size[k]
	return a.closed[k], nil
}

func (a *apartTable) TakeBackEnd(p RunID, g string, i int) error {
	delete(a.groups[string(p)+g], i)
	return nil
}

func (a *apartTable) GroupEnds(p RunID, g string) (out []ChildEnd, err error) {
	for _, e := range a.groups[string(p)+g] {
		out = append(out, e.End)
	}
	return out, nil
}

// shape is the kind of call that starts the child.
type shape struct {
	name        string
	size        int
	each, apart bool
}

var shapes = []shape{{"call", 0, false, false}, {"spawn", 1, false, false}, {"spawn apart", 1, false, true}, {"spawn each", 1, true, false}, {"spawn each apart", 1, true, true}}

// world is a parent p whose call c#0 starts a child k, on a real store.
type world struct {
	t     *testing.T
	st    *Store
	runs  map[RunID]*RunState
	sh    shape
	now   time.Time
	inst  string
	at    int
	lease Lease // the parent's
	req   BeginRequest
}

var bg = context.Background()

func (w *world) no(err error) {
	w.t.Helper()
	if err != nil {
		w.t.Fatal(err)
	}
}

func newWorld(t *testing.T, sh shape) *world {
	m := &memTable{runs: map[RunID]*RunState{}}
	var tab Table = m
	if sh.apart {
		tab = &apartTable{memTable: m, groups: map[string]map[int]GroupChildEnd{}, size: map[string]int{}, closed: map[string]bool{}}
	}
	w := &world{t: t, st: NewStore(tab, StoreOptions{}), runs: m.runs, sh: sh, now: time.Unix(1000, 0)}
	w.pass()
	return w
}

// pass begins the parent's next pass and saves its call's record.
func (w *world) pass() {
	w.t.Helper()
	b, err := w.st.Begin(bg, BeginRequest{Run: "p", Flow: "par", Version: 1, Now: w.now})
	w.no(err)
	w.lease, w.inst, w.at = b.Lease, b.Instance, b.Attempt
	kind := KindCall
	if w.sh.size > 0 {
		kind = KindSpawn
	}
	w.no(w.st.Put(bg, "p", b.Lease, Record{Key: "c#0", ID: "c", Kind: kind, Status: StatusRunning, Attempt: b.Attempt}))
	w.req = BeginRequest{Run: "k", Flow: "kid", Key: "key", Version: 1, Input: []byte(`{}`), InputFP: "fp", Now: w.now,
		Parent: &Parent{Run: "p", Address: Address{Instance: w.inst, Attempt: w.at, Key: "c#0"}.String(), Identity: "key", Size: w.sh.size, Each: w.sh.each}}
}

// resetParent undoes the call and makes it again.
func (w *world) resetParent() {
	w.t.Helper()
	_, err := w.st.Settle(bg, w.lease, Settlement{Run: "p", Status: RunWaiting, Now: w.now})
	w.no(err)
	b, err := w.st.Begin(bg, BeginRequest{Run: "p", Operator: true, Now: w.now})
	w.no(err)
	_, err = w.st.Reset(bg, "p", b.Lease, ResetRequest{From: "c#0", Now: w.now})
	w.no(err)
	w.pass()
}

func (w *world) create(req BeginRequest) Begun {
	w.t.Helper()
	b, _, err := w.st.Create(bg, req)
	w.no(err)
	return b
}

// work begins a pass of a run that is due.
func (w *world) work(id RunID) Lease {
	w.t.Helper()
	st := w.runs[id]
	b, err := w.st.Begin(bg, BeginRequest{Run: id, Flow: st.Flow, Version: 1, InputFP: st.StartFP, Input: st.StartInput, Now: w.now})
	w.no(err)
	if b.Lease == (Lease{}) {
		w.t.Fatalf("run %s is %s: no pass", id, b.Status)
	}
	return b.Lease
}

func (w *world) settle(id RunID, l Lease, s Settlement) {
	w.t.Helper()
	s.Run, s.Now = id, w.now
	_, err := w.st.Settle(bg, l, s)
	w.no(err)
}

func (w *world) done(id RunID) {
	w.settle(id, w.work(id), Settlement{Status: RunDone, Output: []byte(`1`), Codec: JSONCodec})
}

// grandchild gives the running child k a child g, detached or not.
func (w *world) grandchild(l Lease, detached bool) {
	w.t.Helper()
	k := w.runs["k"]
	w.no(w.st.Put(bg, "k", l, Record{Key: "g#0", ID: "g", Kind: KindCall, Status: StatusWaiting, Attempt: k.Attempt, NoEffect: true, Detached: detached}))
	w.create(BeginRequest{Run: "g", Flow: "grand", Key: "gkey", Version: 1, Input: []byte(`{}`), InputFP: "gfp", Now: w.now,
		Parent: &Parent{Run: "k", Address: Address{Instance: k.Instance, Attempt: k.Attempt, Key: "g#0"}.String(), Identity: "gkey", Detached: detached}})
}

// ends are the ends the parent's current call holds.
func (w *world) ends() []ChildEnd {
	w.t.Helper()
	p := w.runs["p"]
	a, _ := ParseAddress(w.req.Parent.Address)
	var out []ChildEnd
	for _, s := range p.Signals {
		switch s.Record.ID {
		case a.EndSignal(), a.EndedSignal():
			var e ChildEnd
			w.no(json.Unmarshal(s.Record.Output, &e))
			out = append(out, e)
		case a.GroupSignal():
			var g GroupEnd
			w.no(json.Unmarshal(s.Record.Output, &g))
			if w.sh.each && (len(g.Children) != 1 || g.Children[0].Status != out[0].Status) {
				w.t.Errorf("Done %+v does not agree with Ended %+v", g, out)
			}
			if !w.sh.each {
				out = append(out, g.Children...)
			}
		}
	}
	return out
}

const (
	here     = "started by this call"
	answered = "answered no before"
	stopping = "still stopping"
	kept     = "kept done"
	pruned   = "pruned"
	refused  = "refused"
	start    = "start"
)

func stillRuns(w *world) { w.create(w.req); w.work("k"); w.resetParent() }
func keptDoneOne(w *world) {
	w.create(w.req)
	w.done("k")
	w.resetParent()
	w.req.KeepDone = true
}
func wasPruned(w *world) { w.req.Pruned = &PrunedChild{Run: "gone", Status: RunDone} }
func not(w *world)       { w.req.Refused = &SavedError{Msg: "no today"} }

// childStates put the world in a state where each named row holds. A key
// is one row, or two joined by "+", the earlier row of the table first.
var childStates = map[string]func(w *world){
	start: func(*world) {},
	here:  func(w *world) { w.create(w.req) },
	answered: func(w *world) {
		not(w)
		w.create(w.req)
		w.req.Refused = nil
	},
	stopping: stillRuns,
	kept:     keptDoneOne,
	pruned:   wasPruned,
	refused:  not,

	here + "+" + stopping: func(w *world) { w.create(w.req); w.work("k") },
	here + "+" + kept:     func(w *world) { w.create(w.req); w.done("k"); w.req.KeepDone = true },
	here + "+" + refused:  func(w *world) { w.create(w.req); not(w) },
	answered + "+" + stopping: func(w *world) { // the refused child had ended done; an operator then reset it alone
		w.create(w.req)
		w.done("k")
		w.resetParent()
		not(w)
		w.create(w.req)
		w.req.Refused = nil
		b, err := w.st.Begin(bg, BeginRequest{Run: "k", Operator: true, Now: w.now})
		w.no(err)
		_, err = w.st.Reset(bg, "k", b.Lease, ResetRequest{From: FromBody, Now: w.now})
		w.no(err)
		w.work("k")
	},
	answered + "+" + kept: func(w *world) {
		w.create(w.req)
		w.done("k")
		w.resetParent()
		not(w)
		w.create(w.req)
		w.req.Refused, w.req.KeepDone = nil, true
	},
	answered + "+" + pruned:  func(w *world) { wasPruned(w); w.create(w.req) },
	answered + "+" + refused: func(w *world) { not(w); w.create(w.req) },
	stopping + "+" + refused: func(w *world) { stillRuns(w); not(w) },
	kept + "+" + refused:     func(w *world) { keptDoneOne(w); not(w) },
	pruned + "+" + refused:   func(w *world) { wasPruned(w); not(w) },
}

// childNever are the pairs that cannot hold at once, and why.
var childNever = map[string]string{
	here + "+" + answered:   "a call that started the child was never answered no: the run would not be its own",
	here + "+" + pruned:     "a run that exists is not pruned",
	stopping + "+" + kept:   "a child that runs has not ended done",
	stopping + "+" + pruned: "a run that exists is not pruned",
	kept + "+" + pruned:     "a run that exists is not pruned",
}

// TestChildStartPairs: whichever two rows of the table hold, the first
// decides; the same start made again, the refusal lifted, answers the same;
// and the call never holds more than one end for the child.
func TestChildStartPairs(t *testing.T) {
	cases := map[string]string{} // state: the row that decides
	for i, r := range childRules {
		cases[r.name] = r.name
		for _, q := range childRules[i+1:] {
			if q.name == start {
				continue // it always holds: the row alone is the pair
			}
			pair := r.name + "+" + q.name
			_, can := childStates[pair]
			if _, never := childNever[pair]; can == never {
				t.Errorf("the pair %q needs a state in childStates, or a reason in childNever", pair)
			}
			if can {
				cases[pair] = r.name
			}
		}
	}
	for state, row := range cases {
		if childStates[state] == nil {
			t.Errorf("the row %q has no state", state)
			continue
		}
		for _, sh := range shapes {
			t.Run(state+"/"+sh.name, func(t *testing.T) {
				w := newWorld(t, sh)
				childStates[state](w)
				first := w.create(w.req)
				w.decided(row, first)
				ends := fmt.Sprintf("%+v", w.ends())
				w.req.Refused = nil
				if again := w.create(w.req); again.Unstarted != first.Unstarted || again.Stopping != first.Stopping {
					t.Errorf("made again: %+v, first %+v", again, first)
				}
				if now := fmt.Sprintf("%+v", w.ends()); now != ends {
					t.Errorf("made again, the call holds %s, first %s", now, ends)
				}
			})
		}
	}
}

// decided checks what the row's answer leaves.
func (w *world) decided(row string, b Begun) {
	w.t.Helper()
	ends, k := w.ends(), w.runs["k"]
	failed := len(ends) == 1 && ends[0].Status == RunFailed
	ok := false
	switch row {
	case here:
		ok = !b.Unstarted && !b.Stopping && k.Attempt == 1 && len(ends) <= 1 && !failed
	case answered:
		ok = b.Unstarted && failed
	case stopping:
		ok = b.Stopping && len(ends) == 0 && k.CancelAsked && len(k.AskedBy) == 1
	case kept:
		ok = !b.Unstarted && len(ends) == 1 && ends[0].Status == RunDone && k.Attempt == 1
	case pruned:
		ok = b.Unstarted && failed && !ends[0].Definite && ends[0].Ref.ID == "gone" && ends[0].Code == "notfound"
	case refused:
		ok = b.Unstarted && failed && ends[0].Definite && ends[0].Ref.ID == "" && k == nil && strings.Contains(ends[0].Err, "today")
	case start:
		ok = !b.Unstarted && !b.Stopping && k != nil && k.Status == RunQueued && len(ends) == 0
	}
	if !ok {
		w.t.Fatalf("row %q answered %+v; ends %+v; child %+v", row, b, ends, k)
	}
}

// RunInline starts children through Begin, by the same decision, but for one
// row: it runs children itself, so one it finds running was left by a process
// that died, and starts again at once.
func TestChildStartPairsInline(t *testing.T) {
	for state, set := range childStates {
		row := strings.Split(state, "+")[0]
		for _, sh := range shapes {
			t.Run(state+"/"+sh.name, func(t *testing.T) {
				w := newWorld(t, sh)
				set(w)
				b, err := w.st.Begin(bg, w.req)
				w.no(err)
				ends, k := w.ends(), w.runs["k"]
				failed := len(ends) == 1 && ends[0].Status == RunFailed
				var ok bool
				switch row {
				case here:
					ok = !b.Unstarted && k.Attempt == 1
				case answered, pruned, refused:
					ok = b.Unstarted && b.Lease == (Lease{}) && failed
				case kept:
					ok = b.Lease == (Lease{}) && len(ends) == 1 && ends[0].Status == RunDone
				case stopping:
					ok = b.Unstarted && failed // refused as well
					if state == stopping {
						ok = b.Lease != (Lease{}) && k.Attempt == 2 && len(ends) == 0
					}
				case start:
					ok = b.Lease != (Lease{}) && k.Status == RunRunning && len(ends) == 0
				}
				if !ok || b.Stopping {
					t.Fatalf("Begin answered %+v; ends %+v; child %+v", b, ends, k)
				}
			})
		}
	}
}

// A start refused while a run of an earlier attempt exists: the run is not
// left to wake later, its running work is waited for, and the end is a
// definite no only when nothing that was done stands, anywhere below it.
func TestRefusedOverAnOldChild(t *testing.T) {
	do := func(st Status, definite bool) Record {
		return Record{Key: "x#0", ID: "x", Kind: KindDo, Request: "x~1", Status: st, Definite: definite, Attempt: 1}
	}
	put := func(w *world, id RunID, l Lease, r Record) { w.no(w.st.Put(bg, id, l, r)) }
	sleep := Record{Key: "z#0", ID: "z", Kind: KindSleep, Status: StatusWaiting, Attempt: 1}
	cases := map[string]struct {
		old      func(w *world) // the child's life before the parent's reset
		stopping bool           // the first answer
		definite bool
	}{
		"never ran": {old: func(*world) {}, definite: true},
		"its request said no": {old: func(w *world) {
			l := w.work("k")
			put(w, "k", l, do(StatusFailed, true))
			w.settle("k", l, Settlement{Status: RunFailed, Anchor: "x#0"})
		}, definite: true},
		"its request may stand": {old: func(w *world) {
			l := w.work("k")
			put(w, "k", l, do(StatusFailed, false))
			w.settle("k", l, Settlement{Status: RunFailed, Anchor: "x#0"})
		}},
		"it did it": {old: func(w *world) {
			l := w.work("k")
			put(w, "k", l, do(StatusDone, true))
			w.settle("k", l, Settlement{Status: RunWaiting})
		}},
		"it only slept": {old: func(w *world) {
			l := w.work("k")
			put(w, "k", l, sleep)
			w.settle("k", l, Settlement{Status: RunWaiting})
		}, definite: true},
		"a job that said no": {old: func(w *world) {
			w.settle("k", w.work("k"), Settlement{Status: RunFailed, BodyTries: 1, BodyDefinite: true})
		}, definite: true},
		"a job that may have": {old: func(w *world) { w.settle("k", w.work("k"), Settlement{Status: RunFailed, BodyTries: 1}) }},
		"a job that was done": {old: func(w *world) { w.done("k") }},
		"its child may have": {old: func(w *world) {
			l := w.work("k")
			w.grandchild(l, false)
			g := w.work("g")
			put(w, "g", g, do(StatusFailed, false))
			w.settle("g", g, Settlement{Status: RunFailed, Anchor: "x#0"})
			w.settle("k", l, Settlement{Status: RunWaiting})
		}},
		"its child is gone": {old: func(w *world) {
			l := w.work("k")
			w.grandchild(l, false)
			w.settle("k", l, Settlement{Status: RunWaiting})
			delete(w.runs, "g")
		}},
		"its child works": {old: func(w *world) {
			l := w.work("k")
			w.grandchild(l, false)
			w.settle("k", l, Settlement{Status: RunWaiting})
			w.work("g")
		}, stopping: true},
		"its detached child works": {old: func(w *world) {
			l := w.work("k")
			w.grandchild(l, true)
			w.settle("k", l, Settlement{Status: RunWaiting})
			w.work("g")
		}},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t, shapes[0])
			w.create(w.req)
			c.old(w)
			w.resetParent()
			not(w)
			b := w.create(w.req)
			if b.Stopping != c.stopping {
				t.Fatalf("Stopping %v, want %v", b.Stopping, c.stopping)
			}
			if g := w.runs["g"]; b.Stopping {
				if len(w.ends()) != 0 || !g.CancelAsked {
					t.Fatalf("told %+v while its work goes on (asked %v)", w.ends(), g.CancelAsked)
				}
				_, err := w.st.Settle(bg, w.lease, Settlement{Run: "p", Status: RunWaiting, Now: w.now})
				w.no(err)
				w.settle("g", Lease{Token: fmt.Sprint(g.Token)}, Settlement{Status: RunFailed}) // whatever its pass asks for
				if p := w.runs["p"]; g.Status != RunCancelled || p.Status != RunQueued {
					t.Fatalf("the work ended %s; the parent is %s, want cancelled and queued", g.Status, p.Status)
				}
				_, err = w.st.Begin(bg, BeginRequest{Run: "p", Flow: "par", Version: 1, Now: w.now})
				w.no(err)
				b = w.create(w.req)
			}
			ends := w.ends()
			if !b.Unstarted || len(ends) != 1 || ends[0].Status != RunFailed || ends[0].Definite != c.definite || ends[0].Ref.ID != "k" {
				t.Fatalf("%+v, ends %+v; want one failed end, definite %v", b, ends, c.definite)
			}
			if k := w.runs["k"]; !k.Status.Ended() {
				t.Errorf("the old child is left %s: it may wake", k.Status)
			}
		})
	}
}

// B3: a detached child of an ended generation is still running, unasked, when
// the call is made again: it is asked, so it ends, and the parent asks again.
func TestStoppingAsksAChildNobodyAsked(t *testing.T) {
	for _, how := range []RunStatus{RunFailed, RunWaiting, RunChanged, RunQueued, RunDone} {
		w := newWorld(t, shapes[1])
		w.create(w.req)
		l := w.work("k")
		w.resetParent()
		w.runs["k"].CancelAsked = false
		if b := w.create(w.req); !b.Stopping {
			t.Fatalf("%+v", b)
		}
		_, err := w.st.Settle(bg, w.lease, Settlement{Run: "p", Status: RunWaiting, Now: w.now})
		w.no(err)
		w.settle("k", l, Settlement{Status: how})
		if k, p := w.runs["k"], w.runs["p"]; !k.Status.Ended() || p.Status != RunQueued {
			t.Errorf("the child settled %s and is %s; the parent is %s, want queued", how, k.Status, p.Status)
		}
	}
}

// The old child may be alive and idle, asked by nobody (detached, of an ended
// generation): the write that refuses its start again ends it with what is
// below it, and says so.
func TestRefusedOverAnIdleChild(t *testing.T) {
	for _, status := range []RunStatus{RunWaiting, RunQueued, RunFailed, RunChanged} {
		w := newWorld(t, shapes[0])
		w.create(w.req)
		l := w.work("k")
		w.grandchild(l, false)
		w.resetParent()
		w.runs["k"].CancelAsked = false
		w.settle("k", l, Settlement{Status: status})
		w.runs["g"].Status = RunWaiting
		not(w)
		b := w.create(w.req)
		for _, id := range []RunID{"k", "g"} {
			if c, ok := Of(b.Changes, id); !ok || c.Status != RunCancelled || w.runs[id].Status != RunCancelled {
				t.Errorf("old child %s: run %s is %s, told %+v; want cancelled", status, id, w.runs[id].Status, c)
			}
		}
		if ends := w.ends(); !b.Unstarted || len(ends) != 1 {
			t.Errorf("old child %s: %+v, ends %+v", status, b, ends)
		}
	}
}
