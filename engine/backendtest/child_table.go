package backendtest

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

var childTableCases = []testCase{
	{"child/every-pair-of-the-start-table", childPairs},
	{"child/refused-over-an-old-run-is-a-failed-attempt", childRefusedOverOld},
}

// childRows are the rows of the one decision of a child start, in order
// (design 6.2.3), but the last, which always holds: started by this call,
// answered no before, still stopping, kept done, its run is gone, starts
// again, and refused with no run ever made.
var childRows = []string{"here", "answered", "stopping", "kept", "gone", "again", "never"}

// kin is a parent whose current call starts a child, once per case.
type kin struct {
	*fixture
	size   int // 0: a Call
	each   bool
	parent workflow.RunID
	pass   backend.Claimed
	nr     backend.NewRun // the start the case makes last
}

func (k *kin) call() {
	k.t.Helper()
	k.pass = k.claimOne("parent", k.parent)
	kind := journal.KindCall
	if k.size > 0 {
		kind = journal.KindSpawn
	}
	k.noErr("put the call", k.be.Put(k.ctx, k.parent, k.pass.Lease, journal.Record{Key: "pay#0", ID: "pay", Kind: kind, Action: "child",
		Status: journal.StatusRunning, Attempt: k.pass.Row.Attempt}))
	k.nr = k.child(k.pass, "pay#0", "child", "kid", func(nr *backend.NewRun) { nr.ID, nr.Parent.Size, nr.Parent.Each = "r_0", k.size, k.each })
}

// start makes the start and returns its answer.
func (k *kin) start() backend.Created {
	k.t.Helper()
	c, err := k.tryCreate(k.nr)
	k.noErr("start the child", err)
	return c
}

func (k *kin) work() backend.Claimed { return k.claimOne("child", "r_0") }

// callAgain resets the parent from its call, which makes it again.
func (k *kin) callAgain() {
	k.t.Helper()
	k.settle(k.pass, journal.Settlement{Status: journal.RunWaiting})
	k.reset(k.parent, journal.ResetRequest{From: "pay#0"})
	k.call()
}

func (k *kin) refuse() { k.nr.Refused = &journal.SavedError{Msg: "not today"} }

func (k *kin) allow() { k.nr.Refused = nil }

// oldDone leaves a child that ended done under an attempt a reset undid.
func (k *kin) oldDone() { k.start(); k.fixture.done(k.work()); k.callAgain() }

// gone leaves the kept key of a child whose run is gone, and the parent's
// call: the run was no child of this parent, which would have kept it.
func (k *kin) gone() {
	k.t.Helper()
	p := k.pruner()
	old := newRun("child", "kid")
	old.ID, old.LibraryKey = "r_0", true
	k.create(old)
	k.fixture.done(k.work())
	k.wait(10 * time.Millisecond)
	if n, err := p.Prune(k.ctx, backend.PruneRequest{Before: k.now(), N: 10}); n != 1 || err != nil {
		k.t.Fatalf("prune: %d, %v", n, err)
	}
	if k.pass.Lease == (journal.Lease{}) {
		k.call()
	}
}

func (k *kin) begin() { k.start() }

// childStates make one row hold, or two.
var childStates = map[string]func(k *kin){
	"here":     (*kin).begin,
	"answered": func(k *kin) { k.refuse(); k.start(); k.allow() },
	"stopping": func(k *kin) { k.start(); k.work(); k.callAgain() },
	"kept":     func(k *kin) { k.oldDone(); k.nr.KeepDone = true },
	"gone":     (*kin).gone,
	"again":    (*kin).oldDone,
	"never":    (*kin).refuse,

	"here+stopping":  func(k *kin) { k.start(); k.work() },
	"here+kept":      func(k *kin) { k.start(); k.fixture.done(k.work()); k.nr.KeepDone = true },
	"here+again":     func(k *kin) { k.start(); k.fixture.done(k.work()) },
	"here+never":     func(k *kin) { k.start(); k.refuse() },
	"answered+gone":  func(k *kin) { k.gone(); k.start() },
	"answered+never": func(k *kin) { k.refuse(); k.start() },
	"stopping+again": func(k *kin) { k.start(); k.work(); k.callAgain() },
	"stopping+never": func(k *kin) { k.start(); k.work(); k.callAgain(); k.refuse() },
	"kept+again":     func(k *kin) { k.oldDone(); k.nr.KeepDone = true },
	"kept+never":     func(k *kin) { k.oldDone(); k.nr.KeepDone = true; k.refuse() },
	"gone+never":     func(k *kin) { k.gone(); k.refuse() },
	"again+never":    func(k *kin) { k.oldDone(); k.refuse() },
}

// childNever are the pairs that cannot hold at once, and why.
var childNever = map[string]string{
	"here+answered":     "a call that started the child was not answered no",
	"here+gone":         "a run that exists is not gone",
	"answered+stopping": "a call is answered no only for a child with no run",
	"answered+kept":     "the same",
	"answered+again":    "the same",
	"stopping+kept":     "a child that runs has not ended done",
	"stopping+gone":     "a run that exists is not gone",
	"kept+gone":         "a run that exists is not gone",
	"gone+again":        "a run that is gone does not exist",
}

// childPairs: whichever two rows of the table hold, the first decides, and
// the same start made again with the refusal lifted answers the same.
func childPairs(t *testing.T, h Harness) {
	states := map[string]string{}
	for i, r := range childRows {
		states[r] = r
		for _, q := range childRows[i+1:] {
			_, can := childStates[r+"+"+q]
			if _, never := childNever[r+"+"+q]; can == never {
				t.Fatalf("the pair %s+%s has neither a state nor a reason", r, q)
			}
			if can {
				states[r+"+"+q] = r
			}
		}
	}
	for state, row := range states {
		for shape, k := range map[string]kin{"call": {}, "spawn": {size: 1}, "spawn each": {size: 1, each: true}} {
			t.Run(state+"/"+shape, func(t *testing.T) {
				k := k
				k.fixture = newFixture(t, h)
				if strings.Contains(state, "gone") {
					k.need(backend.CapPrune)
				}
				k.parent = k.createRun("parent")
				k.call()
				childStates[state](&k)
				refused := k.nr.Refused != nil
				k.answers(row, refused, k.start())
				k.allow()
				k.answers(row, refused, k.start())
			})
		}
	}
}

// ends are the child's ends the parent's current call holds.
func (k *kin) ends() (out []journal.ChildEnd) {
	k.t.Helper()
	at := address(k.pass, "pay#0")
	for _, r := range k.records(k.parent) {
		switch {
		case r.ID == at.EndSignal() || r.ID == at.EndedSignal():
			var e journal.ChildEnd
			k.noErr("read an end", json.Unmarshal(r.Output, &e))
			out = append(out, e)
		case r.ID == at.GroupSignal() && !k.each:
			var g journal.GroupEnd
			k.noErr("read a group's end", json.Unmarshal(r.Output, &g))
			out = append(out, g.Children...)
		}
	}
	return out
}

func (k *kin) answers(row string, refused bool, c backend.Created) {
	k.t.Helper()
	ends := k.ends()
	one := func(s workflow.RunStatus) bool { return len(ends) == 1 && ends[0].Status == s }
	var kid backend.RunRow
	if row == "here" || row == "stopping" || row == "kept" || row == "again" {
		kid = k.get("r_0")
	}
	ok := false
	switch row {
	case "here":
		ok = !c.Unstarted && !c.Stopping && c.ID == "r_0" && kid.Attempt == 1 && !one(journal.RunFailed) && len(ends) <= 1
	case "answered":
		ok = c.Unstarted && one(journal.RunFailed)
	case "stopping":
		ok = c.Stopping && !c.Unstarted && len(ends) == 0 && kid.CancelAsked
	case "kept":
		ok = !c.Unstarted && one(journal.RunDone) && kid.Attempt == 1
	case "again":
		ok = !c.Unstarted && !c.Stopping && c.ID == "r_0" && kid.Attempt == 2
		if refused { // an ordinary attempt that failed before it did anything; the first was done, so no definite no
			ok = ok && kid.Status == journal.RunFailed && one(journal.RunFailed) && !ends[0].Definite && ends[0].Ref.ID == "r_0" && ends[0].Err == "not today"
		} else {
			ok = ok && kid.Status == journal.RunQueued && len(ends) == 0
		}
	case "gone":
		ok = c.Unstarted && c.Pruned && one(journal.RunFailed) && ends[0].Code == "notfound" && !ends[0].Definite && ends[0].Ref.ID == "r_0"
	case "never":
		ok = c.Unstarted && one(journal.RunFailed) && ends[0].Definite && ends[0].Ref.ID == "" && ends[0].Err == "not today"
	}
	if !ok {
		k.t.Fatalf("row %q: answered %+v; the call holds %s; the child %s, attempt %d", row, c, fmt.Sprintf("%+v", ends), kid.Status, kid.Attempt)
	}
}

// childRefusedOverOld: a refused start over a run of an earlier attempt is that
// run's next attempt, failed before it did anything: what the old attempt left
// below it is cancelled in the same write, which says so, and what it did is
// not forgotten: the end is no definite no.
func childRefusedOverOld(t *testing.T, h Harness) {
	f := newFixture(t, h)
	k := kin{fixture: f, parent: f.createRun("parent")}
	k.call()
	k.nr.Parent.Detached = true
	k.start()
	c := k.work()
	f.noErr("put an effect", f.be.Put(f.ctx, "r_0", c.Lease, rec("charge#0", journal.StatusDone)))
	grand := f.callTo(c, "g#0", "grand", "gkid", nil).ID
	f.park(c, "g#0", "gkid")
	// the call moves to the next generation: a continue leaves a detached child alone
	f.settle(k.pass, journal.Settlement{Status: journal.RunQueued, Continue: &journal.Continue{Input: []byte(`{}`), Codec: journal.JSONCodec, Instance: "i_2"}})
	k.call()
	k.refuse()
	var cr backend.Created
	f.changesMatch(func() ([]journal.Change, error) { cr = k.start(); return cr.Changes, nil }, "r_0", grand)
	f.wantStatus("r_0", journal.RunFailed)
	f.wantStatus(grand, journal.RunCancelled)
	if r := f.get("r_0"); r.Attempt != 2 || r.Records != 0 {
		t.Fatalf("the refused child is at attempt %d with %d records, want 2 with none", r.Attempt, r.Records)
	}
	if ends := k.ends(); cr.Unstarted || len(ends) != 1 || ends[0].Status != journal.RunFailed || ends[0].Definite || ends[0].Ref.ID != "r_0" {
		t.Fatalf("%+v; ends %+v; want one failed end that is no definite no", cr, ends)
	}
	if cs := f.claim("n1", 10, "child", "grand"); len(cs) != 0 {
		t.Fatalf("a claim took %+v: a refused start ran a body", cs)
	}
}
