package backendtest

import (
	"encoding/json"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// family is a parent that waits for its Call pay#0 to a child, which is queued.
type family struct {
	parent, child workflow.RunID
	pass          backend.Claimed // the parent's pass that made the call
}

// family makes a family of the flows parent and child, the child under the key
// "kid". edit may change the start of the child; nil changes nothing.
func (f *fixture) family(edit func(*backend.NewRun)) family {
	f.t.Helper()
	fam := family{parent: f.createRun("parent")}
	fam.pass = f.claimOne("parent", fam.parent)
	fam.child = f.callTo(fam.pass, "pay#0", "child", "kid", edit).ID
	f.park(fam.pass, "pay#0", "kid")
	return fam
}

// child is the start of the child that a Call at key makes in the pass c.
func (f *fixture) child(c backend.Claimed, key, flow, childKey string, edit func(*backend.NewRun)) backend.NewRun {
	nr := newRun(flow, childKey)
	nr.LibraryKey = true
	nr.Parent = &journal.Parent{Run: c.Row.ID, Address: address(c, key).String(), Identity: childKey}
	nr.ParentLease, nr.MadeBy = c.Lease, c.Row.ID // a start is a write of the parent's pass
	if edit != nil {
		edit(&nr)
	}
	return nr
}

// putCall saves the record of a Call that waits for its child.
func (f *fixture) putCall(c backend.Claimed, key, flow, childKey string) {
	f.t.Helper()
	f.noErr("put the call", f.be.Put(f.ctx, c.Row.ID, c.Lease, journal.Record{Key: key, ID: journal.SignalName(key), Kind: journal.KindCall,
		Action: flow, Request: childKey, Child: childKey, Status: journal.StatusWaiting, Attempt: c.Row.Attempt}))
}

// callTo saves, in the pass c, the record of a Call at key, and creates the
// child it starts, as the engine does before it parks the parent. edit
// changes the child's NewRun first; nil: nothing.
func (f *fixture) callTo(c backend.Claimed, key, flow, childKey string, edit func(*backend.NewRun)) backend.Created {
	f.t.Helper()
	f.putCall(c, key, flow, childKey)
	cr, err := f.tryCreate(f.child(c, key, flow, childKey, edit))
	f.noErr("create the child of "+key, err)
	return cr
}

// address is where a child that was called at key in the pass c sends its end.
func address(c backend.Claimed, key string) journal.Address {
	return journal.Address{Instance: c.Row.Instance, Attempt: c.Row.Attempt, Key: key}
}

// waitsOn is the settlement of a pass that waits for its Call at key.
func waitsOn(key, childKey string) journal.Settlement {
	return journal.Settlement{Status: journal.RunWaiting, Waits: []journal.Waiting{{Kind: journal.KindCall, Key: key, Child: childKey}}}
}

// park ends the pass c: its run waits for the Call at key.
func (f *fixture) park(c backend.Claimed, key, childKey string) {
	f.t.Helper()
	f.settle(c, waitsOn(key, childKey))
}

// children are the rows of the runs a run started.
func (f *fixture) children(parent workflow.RunID) (out []backend.RunRow) {
	f.t.Helper()
	v, err := f.viewer().View(f.ctx, parent)
	f.noErr("view", err)
	for _, l := range v.Children {
		out = append(out, f.get(l.Run))
	}
	return out
}

// detached makes the child one that lives on when its parent ends.
func detached(nr *backend.NewRun) { nr.Parent.Detached = true }

// operatorLease takes the run for an operator's command and returns the lease.
func (f *fixture) operatorLease(id workflow.RunID) journal.Lease {
	f.t.Helper()
	l, err := f.be.AcquireForOperator(f.ctx, id)
	f.noErr("acquire for an operator", err)
	return l
}

// reset resets the run, as an operator's command does.
func (f *fixture) reset(id workflow.RunID, req journal.ResetRequest) {
	f.t.Helper()
	f.noErr("reset from "+req.From, errOf(f.be.Reset(f.ctx, id, f.operatorLease(id), req)))
}

// resetToCall resets the parent to its Call pay#0, as an operator does, and
// claims the pass that makes the call again. The record of the call is saved;
// the child is not started yet (callAgain).
func (f *fixture) resetToCall(fam family) backend.Claimed {
	f.t.Helper()
	f.reset(fam.parent, journal.ResetRequest{From: "pay#0"})
	c := f.claimOne("parent", fam.parent)
	f.putCall(c, "pay#0", "child", "kid")
	return c
}

// callAgain starts the child of the family again, for the Call made in the pass
// c.
func (f *fixture) callAgain(c backend.Claimed, edit func(*backend.NewRun)) (backend.Created, error) {
	return f.tryCreate(f.child(c, "pay#0", "child", "kid", edit))
}

// childChanged claims the queued child of flow and lets it stop as changed.
func (f *fixture) childChanged(flow string, id workflow.RunID) {
	f.t.Helper()
	c := f.claimOne(flow, id)
	f.noErr("put", f.be.Put(f.ctx, id, c.Lease, rec("step#0", journal.StatusDone))) // a plain job is not resumed
	f.settle(c, journal.Settlement{Status: journal.RunChanged, Err: &journal.SavedError{Msg: "charge#0 is gone", Code: "changed"}})
}

// childActs are, by name, the three things an operator can do with a changed
// child. Each ends the hold the child has on its parent.
var childActs = map[string]func(f *fixture, child workflow.RunID){
	"Resume": func(f *fixture, id workflow.RunID) { f.t.Helper(); f.noErr("resume", errOf(f.be.Resume(f.ctx, id))) },
	"Cancel": func(f *fixture, id workflow.RunID) { f.t.Helper(); f.cancel("a changed child", id, true, nil) },
	"Reset": func(f *fixture, id workflow.RunID) {
		f.t.Helper()
		f.reset(id, journal.ResetRequest{From: journal.FromStart})
	},
}

// endOf is the end the call of the family got from its child. There must be
// exactly one.
func (f *fixture) endOf(fam family, c backend.Claimed) journal.ChildEnd {
	f.t.Helper()
	ends := f.signals(fam.parent, address(c, "pay#0").EndSignal())
	if len(ends) != 1 {
		f.t.Fatalf("the call got %d ends, want 1", len(ends))
	}
	var e journal.ChildEnd
	f.noErr("the end", json.Unmarshal(ends[0].Output, &e))
	return e
}

// wantEnd fails the case unless the end says these two things: whether the child
// surely did nothing (a definite no), and whether nothing it did is left
// standing.
func (f *fixture) wantEnd(what string, e journal.ChildEnd, definite, noEffect bool) {
	f.t.Helper()
	if e.Definite != definite || e.NoEffect != noEffect {
		f.t.Fatalf("%s: the end says definite %v, no effect %v; want %v, %v", what, e.Definite, e.NoEffect, definite, noEffect)
	}
}

// chargeRecord is the record of an effect of the claimed child that took money.
func chargeRecord(kid backend.Claimed) journal.Record {
	return journal.Record{Key: "charge#0", ID: "charge", Kind: journal.KindDo, Action: "charge", Status: journal.StatusDone, Definite: true, Attempt: kid.Row.Attempt, Keyed: true,
		Request: kid.Row.Instance + "/charge~h1#0"}
}
