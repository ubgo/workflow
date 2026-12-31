package journal

import (
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
)

// fz is one random life of a parent with a Call or a Spawn, its children and
// theirs: passes, crashes, refusals that come and go, resets of the parent, an
// operator's acts on a child alone, continues, and children whose run is lost.
// Then everything is let run. No parent may wait for ever, no call may get two
// ends or two Done, and no definite no may be told over something that was
// done or may have been.
type fz struct {
	t      *testing.T
	r      *rand.Rand
	st     *Store
	runs   map[RunID]*RunState
	n      int
	each   bool
	det    bool
	gdet   bool
	now    time.Time
	leases map[RunID]Lease
	acted  map[RunID]bool // truth: an effect of the run is done or may be
	log    []string
	drain  bool
	told   map[string]bool
	lost   map[RunID]bool // runs the store lost, or a prune took
}

func (f *fz) l(s string, a ...any) { f.log = append(f.log, fmt.Sprintf(s, a...)) }
func (f *fz) die(s string, a ...any) {
	f.t.Helper()
	f.t.Fatalf("%s\n%s", fmt.Sprintf(s, a...), strings.Join(f.log, "\n"))
}

func (f *fz) begin(id RunID) bool {
	s := f.runs[id]
	if s == nil || s.Status != RunQueued && s.Status != RunRunning || s.Operator {
		return false
	}
	b, err := f.st.Begin(bg, BeginRequest{Run: id, Flow: s.Flow, Version: 1, InputFP: s.StartFP, Input: s.StartInput, Now: f.now})
	if err != nil {
		f.die("begin %s: %v", id, err)
	}
	delete(f.leases, id)
	if b.Lease == (Lease{}) {
		return false
	}
	f.leases[id] = b.Lease
	return true
}

func (f *fz) settle(id RunID, s Settlement) {
	s.Run, s.Now = id, f.now
	_, err := f.st.Settle(bg, f.leases[id], s)
	delete(f.leases, id)
	if err != nil {
		f.die("settle %s %s: %v", id, s.Status, err)
	}
	f.l("settle %s %s -> %s", id, s.Status, f.runs[id].Status)
	f.checkNew("p")
	if p := f.runs[id].Parent; p != nil {
		f.checkNew(p.Run)
	}
}

func (f *fz) kind() (Kind, int) {
	if f.n == 0 {
		return KindCall, 0
	}
	return KindSpawn, f.n
}

// create asks for the children of owner's call; crash: the pass dies in between.
func (f *fz) create(owner RunID, key, prefix string, n, size int, each, det bool) (stopping bool) {
	o := f.runs[owner]
	rec := o.Calls[key].Record
	for i := 0; i < max(n, 1); i++ {
		k := fmt.Sprintf("%s%d", prefix, i)
		req := BeginRequest{Run: RunID(k), Flow: "f" + prefix, Key: k, Version: 1, Input: []byte("1"), InputFP: "1", Now: f.now, KeepDone: o.KeepDone, ParentLease: f.leases[owner],
			Parent: &Parent{Run: owner, Address: Address{Instance: o.Instance, Attempt: rec.Attempt, Key: key}.String(), Identity: k, Index: i, Size: size, Each: each, Detached: det}}
		if !f.drain && f.r.Intn(4) == 0 {
			req.Refused = &SavedError{Msg: "refused"}
		}
		if c := f.runs[req.Run]; c == nil && f.lost[req.Run] {
			req.Pruned = &PrunedChild{Run: req.Run, Status: RunDone}
			f.acted[req.Run] = true // from here on nobody can say what it did
		} else if c != nil && c.Status == RunRunning && f.leases[req.Run] == (Lease{}) {
			req.LeaseOver = true // its worker died
		}
		b, _, err := f.st.Create(bg, req)
		if err != nil {
			f.die("create %s: %v", k, err)
		}
		f.l("create %s for %s a%d refused=%v keep=%v -> stopping=%v unstarted=%v status=%s", k, owner, rec.Attempt, req.Refused != nil, req.KeepDone, b.Stopping, b.Unstarted, b.Status)
		stopping = stopping || b.Stopping
		f.checkNew(owner)
	}
	return stopping
}

// checkNew judges each end that owner was told since the last call.
func (f *fz) checkNew(owner RunID) {
	o := f.runs[owner]
	if o == nil {
		return
	}
	judge := func(e ChildEnd) {
		if e.Definite && f.truth(RunID(e.Ref.Key)) {
			f.die("a definite no of %s, which acted or may have", e.Ref.Key)
		}
	}
	for _, s := range o.Signals {
		if _, internal := AddressOf(s.Record.ID); !internal || f.told[string(owner)+s.Record.DeliveryID] {
			continue
		}
		f.told[string(owner)+s.Record.DeliveryID] = true
		var e ChildEnd
		var g GroupEnd
		if json.Unmarshal(s.Record.Output, &e) == nil && e.Ref.Key != "" {
			judge(e)
		}
		if json.Unmarshal(s.Record.Output, &g) == nil {
			for _, e := range g.Children {
				judge(e)
			}
		}
	}
}

func (f *fz) truth(id RunID) bool { // something of it or below it was done or may have been
	if f.acted[id] {
		return true
	}
	s := f.runs[id]
	if s == nil {
		return false
	}
	links := append([]ChildLink{}, s.Children...)
	for _, p := range s.Past {
		links = append(links, p.Children...)
	}
	for _, l := range links {
		if c := f.runs[l.Run]; f.truth(l.Run) || c != nil && !c.Status.Ended() && c.Status != RunFailed {
			return true
		}
	}
	return false
}

// asking: the call that started s has not saved yet that it did, so a crashed
// pass may ask again. No prune takes a child then: its parent's tree is live.
func (f *fz) asking(s *RunState) bool {
	if s.Parent == nil || f.runs[s.Parent.Run] == nil {
		return false
	}
	a, _ := ParseAddress(s.Parent.Address)
	o := f.runs[s.Parent.Run]
	c := o.Calls[a.Key]
	return c != nil && a.Instance == o.Instance && a.Attempt == c.Record.Attempt && c.Record.Status == StatusRunning
}

func (f *fz) checkEnds(owner RunID, key string, want int, final bool) (done bool) {
	o := f.runs[owner]
	c := o.Calls[key]
	if c == nil {
		return false
	}
	a := Address{Instance: o.Instance, Attempt: c.Record.Attempt, Key: key}
	each, dones := map[int]int{}, 0
	for _, s := range o.Signals {
		switch s.Record.ID {
		case a.EndSignal():
			dones++
		case a.EndedSignal():
			var e ChildEnd
			_ = json.Unmarshal(s.Record.Output, &e)
			each[e.Index]++
		case a.GroupSignal():
			dones++
			var g GroupEnd
			_ = json.Unmarshal(s.Record.Output, &g)
			if len(g.Children) != want {
				f.die("Done with %d of %d ends", len(g.Children), want)
			}
		}
	}
	for i, n := range each {
		if n > 1 {
			f.die("child %d ended %d times for one call", i, n)
		}
	}
	if dones > 1 {
		f.die("%d Done", dones)
	}
	return dones == 1
}

func (f *fz) parent() {
	if !f.begin("p") {
		return
	}
	k, size := f.kind()
	c := f.runs["p"].Calls["c#0"]
	if c == nil {
		if err := f.st.Put(bg, "p", f.leases["p"], Record{Key: "c#0", ID: "c", Kind: k, Status: StatusRunning, Attempt: f.runs["p"].Attempt, Detached: f.det}); err != nil {
			f.die("put %v", err)
		}
		c = f.runs["p"].Calls["c#0"]
	}
	if c.Record.Status == StatusRunning {
		stop := f.create("p", "c#0", "k", f.n, size, f.each, f.det)
		if !f.drain && f.r.Intn(6) == 0 {
			f.l("parent crashes after create")
			return // stays running: a later begin takes it over
		}
		if stop {
			f.settle("p", Settlement{Status: RunWaiting, Waits: []Waiting{{Kind: k, Key: "c#0"}}})
			return
		}
		r := c.Record
		r.Status = StatusWaiting
		if k == KindSpawn {
			r.Status, r.Definite = StatusDone, true
		}
		if err := f.st.Put(bg, "p", f.leases["p"], r); err != nil {
			f.die("put %v", err)
		}
	}
	if f.checkEnds("p", "c#0", max(f.n, 1), false) {
		f.settle("p", Settlement{Status: []RunStatus{RunDone, RunFailed}[f.r.Intn(2)]})
		return
	}
	a := Address{Instance: f.runs["p"].Instance, Attempt: c.Record.Attempt, Key: "c#0"}
	w := Waiting{Kind: KindCall, Key: "c#0"}
	if k == KindSpawn {
		w = Waiting{Kind: KindWait, Key: "w#0", Signal: a.GroupSignal()}
	}
	f.settle("p", Settlement{Status: RunWaiting, Waits: []Waiting{w}})
}

func (f *fz) child(id RunID) {
	s := f.runs[id]
	if s == nil {
		return
	}
	if f.leases[id] == (Lease{}) {
		if !f.begin(id) {
			return
		}
		f.l("%s begins attempt %d", id, s.Attempt)
		if !f.drain && f.r.Intn(2) == 0 {
			return // stays running for a while
		}
	}
	l := f.leases[id]
	if s.Token != tok(l) { // lost it
		delete(f.leases, id)
		return
	}
	put := func(r Record) {
		r.Attempt = s.Attempt
		if err := f.st.Put(bg, id, l, r); err != nil {
			f.die("put %s %v", id, err)
		}
	}
	switch f.r.Intn(6) {
	case 5: // it does its work, or not, in its body
	case 0:
		put(Record{Key: "e#0", ID: "e", Kind: KindDo, Request: "e", Keyed: true, Status: StatusDone, Definite: true})
		f.acted[id] = true
	case 1:
		if !f.acted[id] {
			put(Record{Key: "u#0", ID: "u", Kind: KindRun, Status: StatusFailed})
			f.acted[id] = true
		}
	default:
		put(Record{Key: "z#0", ID: "z", Kind: KindSleep, Status: StatusDone, Definite: true})
	}
	if id[0] == 'k' && f.r.Intn(2) == 0 {
		if s.Calls["g#0"] == nil {
			put(Record{Key: "g#0", ID: "g", Kind: KindCall, Status: StatusRunning, Detached: f.gdet})
		}
		f.create(id, "g#0", "g"+string(id), 1, 0, false, f.gdet)
	}
	st := []RunStatus{RunDone, RunFailed, RunWaiting, RunChanged, RunQueued}[f.r.Intn(5)]
	if f.drain {
		st = RunDone
	}
	set := Settlement{Status: st, Err: &SavedError{Msg: "e"}, Anchor: "z#0"}
	if st == RunDone {
		set.Err, set.Output = nil, []byte("1")
	}
	if st == RunQueued && f.r.Intn(2) == 0 {
		set.Continue = &Continue{Input: []byte("2"), Instance: NewInstanceID()}
	}
	if ends := st == RunDone || st == RunFailed || set.Continue != nil; ends && len(s.Calls) == 0 { // the body leaves a trace
		set.Anchor, set.BodyDefinite = "", st == RunFailed && f.r.Intn(2) == 0
		f.acted[id] = f.acted[id] || !set.BodyDefinite
	}
	f.settle(id, set)
}

func tok(l Lease) int64 { var n int64; fmt.Sscan(l.Token, &n); return n }

func (f *fz) reset(id RunID, from string) {
	s := f.runs[id]
	if s == nil || s.Status == RunRunning || s.Status == RunCancelled || s.Calls[from] == nil && from != FromStart && from != FromBody {
		return
	}
	b, err := f.st.Begin(bg, BeginRequest{Run: id, Operator: true, Now: f.now})
	if err != nil {
		f.die("operator %v", err)
	}
	keep := f.r.Intn(3) == 0
	_, err = f.st.Reset(bg, id, b.Lease, ResetRequest{From: from, Now: f.now, KeepDone: keep})
	f.l("reset %s from %s keep=%v: %v", id, from, keep, err)
	if err != nil {
		_, _ = f.st.Settle(bg, b.Lease, Settlement{Run: id, Abandon: true, Now: f.now})
		if !errors.Is(err, ErrMisuse) {
			f.die("reset %v", err)
		}
	}
}

// resume is an operator who deployed the right code: a plain job, which has no
// saved call to go on from, starts again by a reset, as the refusal says.
func (f *fz) resume(id RunID) {
	_, err := f.st.Resume(bg, id, f.now)
	f.l("operator resumes %s: %v", id, err)
	if errors.Is(err, ErrMisuse) {
		f.reset(id, FromBody)
	}
}

func TestRandomChildStarts(t *testing.T) {
	stats := map[string]int{}
	for seed := int64(0); seed < lives(4000); seed++ {
		r := rand.New(rand.NewSource(seed))
		m := &memTable{runs: map[RunID]*RunState{}}
		var tab Table = m
		if r.Intn(2) == 0 {
			tab = &apartTable{memTable: m, groups: map[string]map[int]GroupChildEnd{}, size: map[string]int{}, closed: map[string]bool{}}
		}
		f := &fz{t: t, r: r, st: NewStore(tab, StoreOptions{}), runs: m.runs, n: r.Intn(4), each: r.Intn(2) == 0, det: r.Intn(3) == 0, gdet: r.Intn(2) == 0,
			now: time.Unix(1000, 0), leases: map[RunID]Lease{}, acted: map[RunID]bool{}, told: map[string]bool{}, lost: map[RunID]bool{}}
		f.l("seed %d n=%d each=%v det=%v gdet=%v %T", seed, f.n, f.each, f.det, f.gdet, tab)
		if err := newParent(f.st); err != nil {
			t.Fatal(err)
		}
		ids := func() []RunID {
			var out []RunID
			for i := 0; i < max(f.n, 1); i++ {
				out = append(out, RunID(fmt.Sprintf("k%d", i)), RunID(fmt.Sprintf("gk%d0", i)))
			}
			return out
		}
		for step := 0; step < 40; step++ {
			f.now = f.now.Add(time.Second)
			id := ids()[r.Intn(len(ids()))]
			switch x := r.Intn(20); {
			case x < 6:
				f.parent()
			case x < 14:
				f.child(id)
			case x < 16:
				f.reset("p", "c#0")
			case x == 16:
				if s := f.runs[id]; s != nil && !s.Status.Ended() {
					_, err := f.st.Cancel(bg, id, f.now, s.Status == RunRunning && f.leases[id] == (Lease{}))
					f.l("operator cancels %s: %v -> %s", id, err, s.Status)
				}
			case x == 17:
				if s := f.runs[id]; s != nil && (s.Status == RunFailed || s.Status == RunChanged) {
					f.resume(id)
				}
			case x == 18:
				from := FromStart
				if s := f.runs[id]; s != nil && s.isPlainJob() {
					from = FromBody
				}
				f.reset(id, from)
			case x == 19 && r.Intn(3) == 0:
				if s := f.runs[id]; s != nil && s.Status.Ended() && !f.asking(s) { // a pruned generation's child, or one a broken store lost
					f.acted[id] = f.truth(id)
					delete(f.runs, id)
					f.lost[id] = true
					f.l("lost %s", id)
				}
			case x == 19 && r.Intn(4) == 0:
				if s := f.runs[id]; s != nil && s.Status == RunWaiting {
					_, _ = f.st.Deliver(bg, id, Record{ID: "sig", At: f.now})
				}
			}
			for _, id := range append(ids(), "p") { // while what is judged is still there
				f.checkNew(id)
				if st := f.runs[id]; st != nil {
					if two := sameStretch(st); two != "" {
						f.die("%s", two)
					}
				}
			}
		}
		// drain: nobody refuses, nobody crashes, everything that can go on does
		f.drain = true
		f.l("--- drain")
		if s := f.runs["p"]; s.Status == RunFailed || s.Status == RunDone {
			f.reset("p", "c#0")
		}
		for i := 0; i < 60; i++ {
			for _, id := range ids() {
				s := f.runs[id]
				if s == nil {
					continue
				}
				switch s.Status {
				case RunWaiting:
					_, _ = f.st.Deliver(bg, id, Record{ID: "sig", At: f.now})
				case RunChanged:
					f.resume(id)
				}
				f.child(id)
			}
			f.parent()
			if s := f.runs["p"].Status; s == RunDone || s == RunFailed {
				break
			}
		}
		if s := f.runs["p"]; s.Status != RunDone && s.Status != RunFailed {
			f.die("the parent is stuck %s waits %+v", s.Status, s.Waits)
		}
		stats[string(f.runs["p"].Status)]++
	}
	t.Log(stats)
}

// lives is how many random lives a test runs: WF_LIVES, else n.
func lives(n int64) int64 {
	if v, err := strconv.ParseInt(os.Getenv("WF_LIVES"), 10, 64); err == nil {
		return v
	}
	return n
}

func newParent(s *Store) error {
	_, _, err := s.Create(bg, BeginRequest{Run: "p", Flow: "par", Version: 1, Input: []byte("1"), InputFP: "1", Now: time.Unix(1000, 0)})
	return err
}
