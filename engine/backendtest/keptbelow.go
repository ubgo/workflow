package backendtest

import (
	"testing"

	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

func init() { register("child/a-kept-run-below-is-not-asked", childKeptBelow) }

// childKeptBelow: with KeepDone a done run below the child is taken as it is, so
// what a replaced call of it left behind is no reason to refuse: the write that
// starts the child answers as the plan did.
func childKeptBelow(t *testing.T, h Harness) {
	f := newFixture(t, h)
	do := func(key string, attempt int) journal.Record {
		return journal.Record{Key: key, ID: journal.SignalName(key), Kind: journal.KindDo, Action: "act", Request: "req-" + key, Keyed: true, Attempt: attempt, Status: journal.StatusDone}
	}
	down := journal.Settlement{Status: journal.RunFailed, Err: &journal.SavedError{Msg: "down"}}
	top := f.one("top")
	c := f.claimOne("top", top)
	mid := f.callTo(c, "kid#0", "mid", "kid", nil).ID
	f.park(c, "kid#0", "kid")
	k := f.claimOne("mid", mid)
	low := f.callTo(k, "sub#0", "low", "sub", nil).ID
	f.park(k, "sub#0", "sub")
	l := f.claimOne("low", low)
	deep := f.callTo(l, "deep#0", "deep", "deep", nil).ID
	d := f.claimOne("deep", deep)
	f.settle(l, down)
	f.reset(low, journal.ResetRequest{From: "deep#0", NextKey: []string{"deep#0"}}) // deep is replaced
	l = f.claimOne("low", low)
	f.no("put", f.be.Put(f.ctx, deep, d.Lease, do("charge#0", 1))) // and charged since
	f.settle(d, journal.Settlement{Status: journal.RunCancelled})
	f.no("put", f.be.Put(f.ctx, low, l.Lease, do("other#0", 2)))
	f.done(l) // another way
	f.settle(f.claimOne("mid", mid), down)
	f.settle(f.claimOne("top", top), down)
	f.reset(top, journal.ResetRequest{From: "kid#0", KeepDone: true})
	c = f.claimOne("top", top)
	f.putCall(c, "kid#0", "mid", "kid")
	_, err := f.createOne(f.child(c, "kid#0", "mid", "kid", func(nr *backend.NewRun) { nr.KeepDone = true }))
	f.no("the start that the plan and the reset took", err)
}
