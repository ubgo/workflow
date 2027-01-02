package backendtest

import (
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// resetSeen: somebody read the plan of a reset, and its mark comes with the reset. While
// nothing the plan speaks of has changed, the reset is made. Once the child has charged it
// is refused and changes nothing, whether the child still runs or has ended, and the mark
// of a new plan is taken.
func resetSeen(t *testing.T, h Harness) {
	charge := rec("charge#0", journal.StatusDone)
	charge.Kind, charge.Request, charge.Keyed = journal.KindDo, "kid/charge", true
	first, look := rec("first#0", journal.StatusDone), rec("look#0", journal.StatusDone)
	first.ReadOnly, look.ReadOnly = true, true
	sameChild := journal.ResetRequest{From: "pay#0"}
	newChild := journal.ResetRequest{From: "pay#0", NextKey: []string{"pay#0"}}
	for name, c := range map[string]struct {
		puts    []journal.Record // what the child saves between the plan and the reset
		ends    bool             // and then it ends
		req     journal.ResetRequest
		refused bool
	}{
		"nothing happened":               {req: newChild},
		"the child only looked":          {puts: []journal.Record{look}, req: newChild},
		"it charged and still runs":      {puts: []journal.Record{charge}, req: newChild, refused: true},
		"it charged and ended":           {puts: []journal.Record{charge}, ends: true, req: newChild, refused: true},
		"it starts again, and charged":   {puts: []journal.Record{charge}, ends: true, req: sameChild, refused: true},
		"it starts again, and is as was": {req: sameChild},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t, h)
			f.viewer()
			fam := f.family(nil)
			kid := f.claimOne("child", fam.child)
			// Before its first call nobody knows whether the child is a job that does its work in its body.
			f.noErr("put", f.be.Put(f.ctx, fam.child, kid.Lease, first))
			req := c.req
			req.Seen = f.mark(fam.parent, c.req)
			if again := f.mark(fam.parent, c.req); again != req.Seen || again == "" {
				t.Fatalf("two plans of an unchanged run have the marks %q and %q", req.Seen, again)
			}
			if len(c.puts) > 0 {
				f.noErr("put", f.be.Put(f.ctx, fam.child, kid.Lease, c.puts...))
			}
			if c.ends {
				f.settle(kid, journal.Settlement{Status: journal.RunFailed, Err: &journal.SavedError{Msg: "no"}})
				f.settle(f.claimOne("parent", fam.parent), journal.Settlement{Status: journal.RunFailed, Err: &journal.SavedError{Msg: "no"}})
			}
			if !c.refused {
				f.reset(fam.parent, req)
				return
			}
			was, lease := f.get(fam.parent), f.operatorLease(fam.parent)
			f.wantErr("a reset whose plan has changed", errOf(f.be.Reset(f.ctx, fam.parent, lease, req)), journal.ErrPlanChanged)
			f.noErr("give back", errOf(f.be.Settle(f.ctx, lease, journal.Settlement{Run: fam.parent, Abandon: true})))
			if r := f.get(fam.parent); r.Attempt != was.Attempt || r.Status != was.Status {
				t.Fatalf("the refused reset left the run %s at attempt %d, want %s at %d", r.Status, r.Attempt, was.Status, was.Attempt)
			}
			req.Seen = f.mark(fam.parent, c.req)
			f.reset(fam.parent, req)
		})
	}
}

// mark is that of the plan of a reset, as the backend shows the runs now.
func (f *fixture) mark(id workflow.RunID, req journal.ResetRequest) string {
	f.t.Helper()
	read := func(id journal.RunID) (journal.View, error) { return f.be.(backend.Viewer).View(f.ctx, id) }
	v, err := read(id)
	f.noErr("view", err)
	p, err := journal.PlanReset(v, req, read)
	f.noErr("plan", err)
	return p.Mark
}
