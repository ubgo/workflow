package backendtest

import (
	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// callTo saves, in the pass c, the record of a Call at key, and creates the
// child it starts, as the engine does before it parks the parent. edit
// changes the child's NewRun first; nil: nothing.
func (f *fixture) callTo(c backend.Claimed, key, flow, childKey string, edit func(*backend.NewRun)) backend.Created {
	f.t.Helper()
	f.putCall(c, key, flow, childKey)
	cr, err := f.createOne(f.child(c, key, flow, childKey, edit))
	f.no("create the child of "+key, err)
	return cr
}

// putCall saves the record of a Call that waits for its child.
func (f *fixture) putCall(c backend.Claimed, key, flow, childKey string) {
	f.t.Helper()
	f.no("put the call", f.be.Put(f.ctx, c.Row.ID, c.Lease, journal.Record{Key: key, ID: journal.SignalName(key), Kind: journal.KindCall,
		Action: flow, Request: childKey, Child: childKey, Status: journal.StatusWaiting, Attempt: c.Row.Attempt}))
}

// child is the run a Call at key of the pass c starts.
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

// address is where the end of the child that the pass c called at key goes.
func address(c backend.Claimed, key string) journal.Address {
	return journal.Address{Instance: c.Row.Instance, Attempt: c.Row.Attempt, Key: key}
}

// park settles the pass c waiting on its Call at key.
func (f *fixture) park(c backend.Claimed, key, childKey string) {
	f.t.Helper()
	f.settle(c, waitsOn(key, childKey))
}

func waitsOn(key, childKey string) journal.Settlement {
	return journal.Settlement{Status: journal.RunWaiting, Waits: []journal.Waiting{{Kind: journal.KindCall, Key: key, Child: childKey}}}
}

// family is a parent parked on its Call pay#0 to a child that is queued.
type family struct {
	parent, child workflow.RunID
	pass          backend.Claimed // the parent's pass that made the call
}

// family makes one: flows parent and child, the child under the key "kid".
func (f *fixture) family(edit func(*backend.NewRun)) family {
	f.t.Helper()
	fam := family{parent: f.one("parent")}
	fam.pass = f.claimOne("parent", fam.parent)
	fam.child = f.callTo(fam.pass, "pay#0", "child", "kid", edit).ID
	f.park(fam.pass, "pay#0", "kid")
	return fam
}

// again resets the parent from its call, as an operator does, and claims the
// pass that makes the call again; its record is saved, the child not created.
func (f *fixture) again(fam family) backend.Claimed {
	f.t.Helper()
	f.reset(fam.parent, journal.ResetRequest{From: "pay#0"})
	c := f.claimOne("parent", fam.parent)
	f.putCall(c, "pay#0", "child", "kid")
	return c
}

// operator takes an operator's lease on the run.
func (f *fixture) operator(id workflow.RunID) journal.Lease {
	f.t.Helper()
	l, err := f.be.AcquireForOperator(f.ctx, id)
	f.no("acquire for an operator", err)
	return l
}

// reset resets the run under an operator's lease.
func (f *fixture) reset(id workflow.RunID, req journal.ResetRequest) {
	f.t.Helper()
	f.no("reset from "+req.From, only(f.be.Reset(f.ctx, id, f.operator(id), req)))
}

// signals are the kept signals of a name the run's journal holds.
func (f *fixture) signals(id workflow.RunID, name string) []journal.Record {
	f.t.Helper()
	var out []journal.Record
	for _, r := range f.records(id) {
		if r.Kind == journal.KindSignal && r.ID == name {
			out = append(out, r)
		}
	}
	return out
}

// records are what a pass of the run would read.
func (f *fixture) records(id workflow.RunID) []journal.Record {
	f.t.Helper()
	s, err := f.be.Snapshot(f.ctx, id)
	f.no("snapshot", err)
	return s.Records
}

// claimAs claims one run of flow with bodies of the versions given.
func (f *fixture) claimAs(node, flow string, max int, vs ...backend.ServedVersion) []backend.Claimed {
	f.t.Helper()
	req := f.request(node, max)
	req.Flows[flow] = backend.ServedFlow{Versions: vs}
	cs, _, err := f.be.Claim(f.ctx, req)
	f.no("claim", err)
	return cs
}

// done ends a pass done.
func (f *fixture) done(c backend.Claimed) {
	f.t.Helper()
	f.settle(c, journal.Settlement{Status: journal.RunDone, Output: []byte(`1`), Codec: journal.JSONCodec})
}
