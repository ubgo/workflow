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

// childRows are the cases a child start is judged by, in this order; the first
// that holds decides:
//   - here: this very call started the child already;
//   - answered: this call was answered no before;
//   - stopping: the old attempt of the child still runs;
//   - kept: the child is done, and the call keeps a done child;
//   - gone: the run of the child was pruned;
//   - again: the child has ended, and starts again;
//   - never: the start is refused, and there was never a run.
var childRows = []string{"here", "answered", "stopping", "kept", "gone", "again", "never"}

// kin is a parent and the child its current call starts.
type kin struct {
	*fixture
	size   int  // the size of the Spawn, 0 for a Call
	each   bool // the Spawn has ReportEach
	parent workflow.RunID
	pass   backend.Claimed
	nr     backend.NewRun // the start the case makes last
}

// call claims the parent and saves its call to the child, and prepares the
// start.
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

// work claims the child.
func (k *kin) work() backend.Claimed { return k.claimOne("child", "r_0") }

// callAgain resets the parent from its call, which makes it again.
func (k *kin) callAgain() {
	k.t.Helper()
	k.settle(k.pass, journal.Settlement{Status: journal.RunWaiting})
	k.reset(k.parent, journal.ResetRequest{From: "pay#0"})
	k.call()
}

// refuse makes the next start one that is refused.
func (k *kin) refuse() { k.nr.Refused = &journal.SavedError{Msg: "not today"} }

// allow makes the next start one that is not refused.
func (k *kin) allow() { k.nr.Refused = nil }

// oldDone leaves a child that ended done, and the call made again after a reset
// of the parent.
func (k *kin) oldDone() { k.start(); k.fixture.done(k.work()); k.callAgain() }

// gone leaves a child key whose run was pruned, and the call. The run was
// started on its own: a child of this parent would not have been pruned.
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

// begin makes the start, for a case that does nothing else.
func (k *kin) begin() { k.start() }

// childStates bring about one row of childRows, or two at the same time
// ("here+kept").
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

// childNever are the pairs of rows that cannot hold at the same time, and why.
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

// childPairs: whichever two rows of childRows hold, the first decides. The same
// start made again, no longer refused, gets the same answer.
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

// answers fails the case unless the answer c, the ends the call holds and the
// row of the child are what the row of childRows says. refused is whether the
// start was refused.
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
		if refused {
			// An attempt that failed before it did anything. The first one was
			// done, so the end is no definite no.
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

// childRefusedOverOld: a start is refused, and the child has a run of an earlier
// attempt. The refusal becomes the next attempt of that run, failed before it
// did anything. What the old attempt left running below it is cancelled in the
// same write, and the answer names those runs. The end is no definite no, since
// the old attempt did something.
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
