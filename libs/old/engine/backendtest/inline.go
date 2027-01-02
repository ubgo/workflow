package backendtest

import (
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// The store that workflow.RunInline takes over the runs of the backend (Harness.Inline). Its
// Begin gives a run out without a claim, so it has to write what a claim writes: until when
// the run is taken, and by whom. What stood there is of whoever had the run before.
var inlineCases = []testCase{
	{"inline/after-a-dead-worker-it-is-alone", inlineAfterWorker},
	{"inline/after-a-lost-operator-it-is-alone", inlineAfterOperator},
	{"inline/its-operator-holds-the-run", inlineOperator},
}

// inline is the store of the harness over the backend of the case.
func (f *fixture) inline(h Harness) journal.InlineStore {
	f.t.Helper()
	if h.Inline == nil {
		f.t.Skip("Harness.Inline is not set: no store for RunInline over the runs of this backend")
	}
	return h.Inline(f.be)
}

// beginInline takes the run for a pass of RunInline.
func (f *fixture) beginInline(st journal.InlineStore, nr backend.NewRun) journal.Lease {
	f.t.Helper()
	b, err := st.Begin(f.ctx, journal.BeginRequest{Run: nr.ID, Flow: nr.Flow, Version: nr.Version, Input: nr.Input, InputFP: nr.InputFP,
		KeyHash: nr.KeyHash, Now: f.now(), Inline: true})
	if err != nil || b.Lease == (journal.Lease{}) || b.Status != journal.RunRunning {
		f.t.Fatalf("setting: the inline pass did not get the run: %s, %v", b.Status, err)
	}
	return b.Lease
}

// aloneWith fails the case unless the inline pass keeps the run, however long it works: no
// worker takes it, a cancel asks and does not end it, and the pass still saves and ends it.
func (f *fixture) aloneWith(st journal.InlineStore, id workflow.RunID, lease journal.Lease) {
	f.t.Helper()
	for _, d := range []time.Duration{0, 2 * pastOperatorLease, 24 * time.Hour} {
		f.wait(d)
		if cs := f.claim("n2", 10, f.get(id).Flow); len(cs) != 0 {
			f.t.Fatalf("a worker took the run that an inline pass has, %v after the last look: its calls are made twice", d)
		}
	}
	f.cancel("the run of an inline pass", id, false, nil)
	f.wantStatus(id, journal.RunRunning)
	f.noErr("the put of the inline pass", st.Put(f.ctx, id, lease, rec("a#0", journal.StatusDone)))
	f.noErr("the settle of the inline pass", errOf(st.Settle(f.ctx, lease, journal.Settlement{Run: id, Status: journal.RunDone, Now: f.now()})))
}

// inlineAfterWorker: a worker dies in the middle of a run, and RunInline goes on with it once
// the lease is over. A pass in this process has no lease that ends.
func inlineAfterWorker(t *testing.T, h Harness) {
	f := newFixture(t, h)
	st := f.inline(h)
	nr := newRun("in", "")
	f.create(nr)
	dead := f.claimOne("in", nr.ID)
	f.wait(2 * f.lease)
	lease := f.beginInline(st, nr)
	f.wantLeaseLost("a late put of the dead worker", f.be.Put(f.ctx, nr.ID, dead.Lease, rec("late#0", journal.StatusDone)))
	f.aloneWith(st, nr.ID, lease)
}

// inlineAfterOperator: an operator took the run and never came back, and RunInline goes on
// with it, before the operator's lease is over.
func inlineAfterOperator(t *testing.T, h Harness) {
	f := newFixture(t, h)
	st := f.inline(h)
	nr := newRun("in", "")
	f.create(nr)
	f.operatorLease(nr.ID)
	f.aloneWith(st, nr.ID, f.beginInline(st, nr))
}

// inlineOperator: RunInline with ResetFrom takes the run as an operator does first. Nobody
// else gets the run until the lease is over, or the operator gives it back.
func inlineOperator(t *testing.T, h Harness) {
	for _, dies := range []bool{false, true} {
		f := newFixture(t, h)
		st := f.inline(h)
		id := f.createRun("in")
		b, err := st.Begin(f.ctx, journal.BeginRequest{Run: id, Operator: true, Now: f.now()})
		if err != nil || b.Lease == (journal.Lease{}) {
			t.Fatalf("setting: the inline operator did not get the run: %v", err)
		}
		_, err = f.be.AcquireForOperator(f.ctx, id)
		f.wantErr("a second operator", err, journal.ErrLeaseLost)
		if cs := f.claim("n2", 10, "in"); len(cs) != 0 {
			t.Fatal("a worker took the run that an inline operator holds")
		}
		if dies {
			f.wait(pastOperatorLease)
		} else {
			f.noErr("give back", errOf(st.Settle(f.ctx, b.Lease, journal.Settlement{Run: id, Abandon: true, Now: f.now()})))
		}
		f.claimOne("in", id)
	}
}
