package journal

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
)

// apartTable is a table with every optional ability: it keeps group ends apart
// from the parent, and tells which runs are live.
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

// Live implements LiveTx, so the random starts run with that ability too.
func (a *apartTable) Live(ids []RunID) (out []RunID, err error) {
	for _, id := range slices.Backward(ids) { // any order will do
		if st := a.runs[id]; st != nil && !st.Status.Ended() {
			out = append(out, id)
		}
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
	w.req = BeginRequest{Run: "k", Flow: "kid", Key: "key", Version: 1, Input: []byte(`{}`), InputFP: "fp", Now: w.now, ParentLease: b.Lease,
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

// grandchild gives the child k, running under l, a child g, detached or not.
func (w *world) grandchild(l Lease, detached bool) {
	w.t.Helper()
	k := w.runs["k"]
	w.no(w.st.Put(bg, "k", l, Record{Key: "g#0", ID: "g", Kind: KindCall, Status: StatusWaiting, Attempt: k.Attempt, NoEffect: true, Detached: detached}))
	w.create(BeginRequest{Run: "g", Flow: "grand", Key: "gkey", Version: 1, Input: []byte(`{}`), InputFP: "gfp", Now: w.now, ParentLease: l,
		Parent: &Parent{Run: "k", Address: Address{Instance: k.Instance, Attempt: k.Attempt, Key: "g#0"}.String(), Identity: "gkey", Detached: detached}})
}

// thinned lets the child take a signal and continue as new, and prunes the
// generation that did.
func (w *world) thinned() {
	w.t.Helper()
	l := w.work("k")
	_, err := w.st.Deliver(bg, "k", Record{ID: "ev", Output: []byte(`1`), At: w.now})
	w.no(err)
	k := w.runs["k"]
	w.no(w.st.Put(bg, "k", l, Record{Key: "ev#0", ID: "ev", Kind: KindWait, Status: StatusDone, Attempt: 1, Took: k.Signals[0].Record.Key}))
	w.settle("k", l, Settlement{Status: RunQueued, Continue: &Continue{Input: []byte(`{}`), Codec: JSONCodec, Instance: "i_2"}})
	if got, err := PruneOld(k, w.now.Add(time.Second), Below{Final: func([]RunID) (bool, error) { return true, nil }, GaveBack: func([]RunID) (bool, error) { return false, nil }}); err != nil || len(got.Instances) != 1 {
		w.t.Fatalf("prune the old generation: %+v, %v", got, err)
	}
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
	missing  = "run is gone"
	lost     = "its signals are gone"
	again    = "starts again"
	never    = "refused, never made"
	made     = "new"
)

func not(w *world)       { w.req.Refused = &SavedError{Msg: "no today"} }
func stillRuns(w *world) { w.create(w.req); w.work("k"); w.resetParent() }
func oldDone(w *world)   { w.create(w.req); w.done("k"); w.resetParent() }
func keepOld(w *world)   { oldDone(w); w.req.KeepDone = true }
func wasPruned(w *world) { w.req.Pruned = &PrunedChild{Run: "gone", Status: RunDone} }
func lostHere(w *world)  { w.create(w.req); w.thinned(); w.done("k") }
func lostOld(w *world)   { lostHere(w); w.resetParent() }
func startHere(w *world) { w.create(w.req) }
func with(fs ...func(*world)) func(*world) {
	return func(w *world) {
		for _, f := range fs {
			f(w)
		}
	}
}

// childStates put the world in a state where each named row holds. A key is
// one row, or two joined by "+", the earlier row of the table first.
var childStates = map[string]func(w *world){
	here:     startHere,
	answered: with(not, startHere, func(w *world) { w.req.Refused = nil }),
	stopping: stillRuns,
	kept:     keepOld,
	missing:  wasPruned,
	lost:     lostOld,
	again:    oldDone,
	never:    not,
	made:     func(*world) {},

	here + "+" + stopping:    func(w *world) { w.create(w.req); w.work("k") },
	here + "+" + kept:        func(w *world) { w.create(w.req); w.done("k"); w.req.KeepDone = true },
	here + "+" + again:       func(w *world) { w.create(w.req); w.done("k") },
	here + "+" + lost:        lostHere,
	here + "+" + never:       with(startHere, not),
	answered + "+" + missing: with(wasPruned, startHere),
	answered + "+" + lost:    with(lostOld, startHere),
	answered + "+" + again:   with(lostOld, startHere),
	answered + "+" + never:   with(not, startHere),
	stopping + "+" + lost:    with(startHere, (*world).thinned, func(w *world) { w.work("k"); w.resetParent() }),
	stopping + "+" + again:   stillRuns,
	stopping + "+" + never:   with(stillRuns, not),
	kept + "+" + lost:        with(lostOld, func(w *world) { w.req.KeepDone = true }),
	kept + "+" + again:       keepOld,
	kept + "+" + never:       with(keepOld, not),
	missing + "+" + never:    with(wasPruned, not),
	lost + "+" + again:       lostOld,
	lost + "+" + never:       with(lostOld, not),
	again + "+" + never:      with(oldDone, not),
}

// childNever are the pairs that cannot hold at once, and why.
var childNever = map[string]string{
	here + "+" + answered:     "a call that started the child was never answered no: the run would not be its own",
	here + "+" + missing:      "a run that exists is not gone",
	answered + "+" + stopping: "a call answered no started none, and only an operator could set an old child of it going",
	answered + "+" + kept:     "a child kept done is never answered no: its row comes first",
	stopping + "+" + kept:     "a child that runs has not ended done",
	stopping + "+" + missing:  "a run that exists is not gone",
	kept + "+" + missing:      "a run that exists is not gone",
	missing + "+" + lost:      "a run that is gone does not exist",
	missing + "+" + again:     "a run that is gone does not exist",
}

// childCases are every row alone and every pair, by the row that decides.
func childCases(t *testing.T) map[string]string {
	cases := map[string]string{}
	for i, r := range childRules {
		cases[r.name] = r.name
		for _, q := range childRules[i+1:] {
			if q.name == made {
				continue // it always holds: the row alone is the pair
			}
			pair := r.name + "+" + q.name
			_, can := childStates[pair]
			if _, no := childNever[pair]; can == no {
				t.Errorf("the pair %q needs a state in childStates, or a reason in childNever", pair)
			}
			if can {
				cases[pair] = r.name
			}
		}
	}
	for state := range cases {
		if childStates[state] == nil {
			t.Fatalf("the row %q has no state", state)
		}
	}
	return cases
}

// TestChildStartPairs: whichever two rows of the table hold, the first
// decides; the same start made again, the refusal lifted, answers the same;
// and the call never holds more than one end for the child.
func TestChildStartPairs(t *testing.T) {
	for state, row := range childCases(t) {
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
	ends, k, p := w.ends(), w.runs["k"], w.runs["p"]
	failed := len(ends) == 1 && ends[0].Status == RunFailed
	links := func(id RunID) int {
		n := 0
		for _, l := range p.Children {
			if l.Run == id && l.Record == "c#0" {
				n++
			}
		}
		return n
	}
	ok := false
	switch row {
	case here:
		ok = !b.Unstarted && !b.Stopping && k.Attempt == 1 && len(ends) <= 1 && !failed && links("k") == 1
	case answered:
		ok = b.Unstarted && failed && (k == nil || k.Attempt == 1 && k.Status == RunDone)
	case stopping:
		ok = b.Stopping && len(ends) == 0 && k.CancelAsked && len(k.AskedBy) == 1
	case kept:
		ok = !b.Unstarted && len(ends) == 1 && ends[0].Status == RunDone && k.Attempt == 1 && links("k") == 1 && k.Parent.Address == w.req.Parent.Address
	case missing:
		ok = b.Unstarted && failed && !ends[0].Definite && ends[0].Ref.ID == "gone" && ends[0].Code == "notfound" && links("gone") == 1
	case lost: // the child as it was: with DropSignals the call would start it
		ok = b.Unstarted && failed && !ends[0].Definite && ends[0].Ref.ID == "k" && ends[0].Code == "notfound" && links("k") == 1 &&
			k.Attempt == 1 && k.Status == RunDone && strings.Contains(ends[0].Err, "generation 1 of child run k")
	case again:
		ok = !b.Unstarted && !b.Stopping && k.Attempt == 2 && links("k") == 1
		if w.req.Refused == nil {
			ok = ok && k.Status == RunQueued && len(ends) == 0
		} else { // an ordinary attempt that failed before it did anything; the first was done, so no definite no
			ok = ok && k.Status == RunFailed && k.Refused && failed && ends[0].Ref.ID == "k" && !ends[0].Definite && strings.Contains(ends[0].Err, "today")
		}
	case never:
		ok = b.Unstarted && failed && ends[0].Definite && ends[0].Ref.ID == "" && k == nil && strings.Contains(ends[0].Err, "today")
	case made:
		ok = !b.Unstarted && !b.Stopping && k != nil && k.Status == RunQueued && len(ends) == 0
	}
	if !ok {
		w.t.Fatalf("row %q answered %+v; ends %+v; child %+v", row, b, ends, k)
	}
}

// RunInline starts children through Begin, by the same decision. Its passes
// end with their process, so a child it finds running is dead: LeaseOver.
func TestChildStartPairsInline(t *testing.T) {
	for state, row := range childCases(t) {
		for _, sh := range shapes {
			t.Run(state+"/"+sh.name, func(t *testing.T) {
				w := newWorld(t, sh)
				childStates[state](w)
				w.req.LeaseOver = true
				b, err := w.st.Begin(bg, w.req)
				w.no(err)
				ends, k := w.ends(), w.runs["k"]
				failed := len(ends) == 1 && ends[0].Status == RunFailed
				if row == stopping { // the next row that holds
					if row = again; state == stopping+"+"+lost {
						row = lost
					}
				}
				var ok bool
				switch row {
				case here:
					ok = !b.Unstarted && k.Attempt == 1
				case answered, missing, lost, never:
					ok = b.Unstarted && b.Lease == (Lease{}) && failed
				case kept:
					ok = b.Lease == (Lease{}) && len(ends) == 1 && ends[0].Status == RunDone
				case again:
					ok = k.Attempt == 2 && b.Lease != (Lease{}) && len(ends) == 0
					if w.req.Refused != nil {
						ok = k.Attempt == 2 && b.Lease == (Lease{}) && failed && k.Refused
					}
				case made:
					ok = b.Lease != (Lease{}) && k.Status == RunRunning && len(ends) == 0
				}
				if !ok || b.Stopping {
					t.Fatalf("Begin answered %+v; ends %+v; child %+v", b, ends, k)
				}
			})
		}
	}
}

// A start is a write of the parent's pass: one that comes late, from a pass
// whose lease is over, starts nothing, however the parent moved on.
func TestLateChildStartChangesNothing(t *testing.T) {
	for name, moved := range map[string]func(w *world){
		"cancelled by an operator, the worker dead": func(w *world) { _, err := w.st.Cancel(bg, "p", w.now, true); w.no(err) },
		"claimed by another":                        func(w *world) { w.work("p") },
		"parked":                                    func(w *world) { w.settle("p", w.lease, Settlement{Status: RunWaiting}) },
		"ended":                                     func(w *world) { w.settle("p", w.lease, Settlement{Status: RunFailed}) },
	} {
		for _, state := range []string{made, again, never} {
			w := newWorld(t, shapes[0])
			childStates[state](w)
			req := w.req
			moved(w)
			was := fmt.Sprintf("%+v", w.runs["k"])
			if _, _, err := w.st.Create(bg, req); !errors.Is(err, ErrLeaseLost) {
				t.Errorf("%s, row %q: %v, want ErrLeaseLost", name, state, err)
			}
			if now := fmt.Sprintf("%+v", w.runs["k"]); now != was {
				t.Errorf("%s, row %q: the late start changed the child: %s", name, state, now)
			}
		}
	}
}

// What a start asks of the child's flow counts only where a body would run:
// an input it does not read, and the version when the call names none.
func TestChildStartAsksOnlyWhereItRuns(t *testing.T) {
	for state, row := range childCases(t) {
		runs := row == made || row == again && !strings.HasSuffix(state, never)
		w := newWorld(t, shapes[0])
		childStates[state](w)
		unfit := w.req
		unfit.Unfit = &SavedError{Msg: "no field card"}
		if _, _, err := w.st.Create(bg, unfit); errors.Is(err, ErrDecode) != runs {
			t.Errorf("state %q, an input that does not fit: %v", state, err)
		}
		w = newWorld(t, shapes[0])
		childStates[state](w)
		w.req.Version = 0
		asked := false
		w.req.PinNow = func() (int, error) { asked = true; return 7, nil }
		w.create(w.req)
		if asked != runs || runs && w.runs["k"].Pin != 7 {
			t.Errorf("state %q: the version was asked for: %v", state, asked)
		}
	}
}

// effect is one effect as a pass saves it.
func effect(st Status, definite, keyed bool) Record {
	return Record{Key: "x#0", ID: "x", Kind: KindDo, Request: "x~1", Status: st, Definite: definite, Keyed: keyed, Attempt: 1}
}

// The end of a refused start over an earlier attempt is an ordinary failed
// child's: a definite no only when nothing any attempt did stands or may.
func TestDefiniteOverEarlierAttempts(t *testing.T) {
	put := func(w *world, id RunID, l Lease, r Record) {
		r.Attempt = w.runs[id].Attempt
		w.no(w.st.Put(bg, id, l, r))
	}
	fails := func(st Status, definite, keyed bool) func(*world) {
		return func(w *world) {
			l := w.work("k")
			put(w, "k", l, effect(st, definite, keyed))
			w.settle("k", l, Settlement{Status: RunFailed, Anchor: "x#0"})
		}
	}
	job := func(s Settlement) func(*world) { return func(w *world) { w.settle("k", w.work("k"), s) } }
	next := func(w *world) { w.resetParent(); w.create(w.req) }
	cases := map[string]struct {
		life     func(w *world)
		definite bool
	}{
		"never ran":                                          {func(*world) {}, true},
		"its request said no":                                {fails(StatusFailed, true, true), true},
		"its request may stand":                              {fails(StatusFailed, false, true), false},
		"it did it":                                          {fails(StatusDone, true, true), false},
		"unknown, then no, one key":                          {with(fails(StatusFailed, false, true), next, fails(StatusFailed, true, true)), true},
		"unknown, then no, without a key":                    {with(fails(StatusFailed, false, false), next, fails(StatusFailed, true, false)), false},
		"a job that said no":                                 {job(Settlement{Status: RunFailed, BodyDefinite: true}), true},
		"a job that may have":                                {job(Settlement{Status: RunFailed}), false},
		"a job that was done":                                {job(Settlement{Status: RunDone, Output: []byte(`1`)}), false},
		"a job, unknown, then no, one key":                   {with(job(Settlement{Status: RunFailed, BodyKeyed: true}), next, job(Settlement{Status: RunFailed, BodyDefinite: true, BodyKeyed: true})), true},
		"a job, unknown, then no, no key":                    {with(job(Settlement{Status: RunFailed}), next, job(Settlement{Status: RunFailed, BodyDefinite: true})), false},
		"a job, unknown under its key, then a no without it": {with(job(Settlement{Status: RunFailed, BodyKeyed: true}), next, job(Settlement{Status: RunFailed, BodyDefinite: true, BodyUnsure: true})), false},
		"a job, done, then no":                               {with(job(Settlement{Status: RunDone, Output: []byte(`1`), BodyKeyed: true}), next, job(Settlement{Status: RunFailed, BodyDefinite: true, BodyKeyed: true})), false},
		"a job that continued, then no": {func(w *world) {
			w.settle("k", w.work("k"), Settlement{Status: RunQueued, Continue: &Continue{Input: []byte(`{"p":2}`), Codec: JSONCodec, Instance: "i_2"}})
			w.settle("k", w.work("k"), Settlement{Status: RunFailed, BodyDefinite: true})
		}, false},
		"its own child is queued": {func(w *world) {
			l := w.work("k")
			w.grandchild(l, false)
			w.runs["k"].Calls["g#0"].Record.NoEffect = false
			w.settle("k", l, Settlement{Status: RunFailed})
		}, false},
		"refused twice": {with(next, func(w *world) { w.resetParent(); not(w); w.create(w.req); w.req.Refused = nil }), true},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t, shapes[0])
			w.create(w.req)
			c.life(w)
			w.resetParent()
			not(w)
			b := w.create(w.req)
			ends := w.ends()
			if b.Unstarted || len(ends) != 1 || ends[0].Status != RunFailed || ends[0].Definite != c.definite || ends[0].Ref.ID != "k" {
				t.Fatalf("%+v, ends %+v; want one failed end, definite %v", b, ends, c.definite)
			}
		})
	}
}

// A start again ends what the whole old attempt left below it, detached
// children of its ended generations too, refused or not.
func TestStartAgainEndsEveryGenerationsChildren(t *testing.T) {
	for _, refuse := range []bool{false, true} {
		w := newWorld(t, shapes[0])
		w.create(w.req)
		l := w.work("k")
		w.grandchild(l, true)
		w.settle("k", l, Settlement{Status: RunQueued, Continue: &Continue{Input: []byte(`{"p":2}`), Codec: JSONCodec, Instance: "i_2"}})
		if s := w.runs["g"].Status; s != RunQueued {
			t.Fatalf("a continue left the detached child %s", s)
		}
		w.done("k")
		w.resetParent()
		if refuse {
			not(w)
		}
		if b := w.create(w.req); w.runs["g"].Status != RunCancelled {
			t.Errorf("refused %v: the detached child of generation 1 is %s", refuse, w.runs["g"].Status)
		} else if c, ok := ChangeOf(b.Changes, "g"); !ok || c.Status != RunCancelled {
			t.Errorf("refused %v: nobody is told of it: %+v", refuse, b.Changes)
		}
	}
}

// A child nobody asked to stop (detached, of an ended generation) is asked
// when the call is made again: it ends, and the parent asks again.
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
		w.settle("p", w.lease, Settlement{Status: RunWaiting})
		w.settle("k", l, Settlement{Status: how})
		if k, p := w.runs["k"], w.runs["p"]; !k.Status.Ended() || p.Status != RunQueued {
			t.Errorf("the child settled %s and is %s; the parent is %s, want queued", how, k.Status, p.Status)
		}
	}
}

// A child whose lease has run out is not waited for: it starts again, and
// nothing its old worker sends later is taken.
func TestDeadWorkersChildStartsAgain(t *testing.T) {
	w := newWorld(t, shapes[0])
	w.create(w.req)
	l := w.work("k")
	w.resetParent()
	w.req.LeaseOver = true
	if b := w.create(w.req); b.Stopping || w.runs["k"].Status != RunQueued || w.runs["k"].Attempt != 2 {
		t.Fatalf("%+v; the child is %s", b, w.runs["k"].Status)
	}
	if _, err := w.st.Settle(bg, l, Settlement{Run: "k", Status: RunDone, Now: w.now}); !errors.Is(err, ErrLeaseLost) {
		t.Errorf("the old worker's settle: %v, want ErrLeaseLost", err)
	}
}

// reader answers View by run id.
func reader(m map[RunID]View) ReadRun {
	return func(id RunID) (View, error) {
		if v, ok := m[id]; ok {
			return v, nil
		}
		return View{}, ErrNotFound
	}
}

// C1 on the guard alone: the grandchild g was started by attempt 1 of k only.
func TestTheGuardSeesAGrandchild(t *testing.T) {
	charge := Record{Key: "card#0", ID: "card", Kind: KindDo, Request: "g/card", Keyed: true, Status: StatusDone, Definite: true, Attempt: 1}
	lost := charge
	lost.Status, lost.Definite = StatusFailed, false
	for name, g := range map[string]View{
		"done":             {Run: "g", Status: RunDone, Attempt: 1, Generation: 1, Records: []Record{charge}},
		"unknown":          {Run: "g", Status: RunFailed, Attempt: 1, Generation: 1, Records: []Record{lost}},
		"job done":         {Run: "g", Status: RunDone, Attempt: 1, Generation: 1, BodyKey: "g/~body", BodyEnd: BodyDone},
		"still running":    {Run: "g", Status: RunRunning, Attempt: 1, Generation: 1},
		"moved to history": {Run: "g", Status: RunDone, Attempt: 2, Generation: 1, Past: []Stretch{{Attempt: 1, Generation: 1, Records: []Record{charge}}}},
	} {
		k := View{Run: "k", Status: RunDone, Attempt: 2, Generation: 1, Past: []Stretch{{Attempt: 1, Generation: 1,
			Records:  []Record{{Key: "charge#0", ID: "charge", Kind: KindCall, Request: "r100", Status: StatusDone, Attempt: 1}},
			Children: []ChildLink{{Record: "charge#0", Run: "g", Identity: "r100"}}}}}
		w := childWalk{read: reader(map[RunID]View{"k": k, "g": g}), call: "pay#0"}
		if found, err := w.askAbout("k", "pay#0", compensationClaim{made: true, inherited: true}); len(found.asks) != 1 || err != nil {
			t.Errorf("%s: the guard asks %v, %v", name, found.asks, err)
		}
	}
}
