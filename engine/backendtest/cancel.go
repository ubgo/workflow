package backendtest

import (
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

var cancelCases = []testCase{
	{"cancel/running-is-a-request", cancelRunning},
	{"cancel/idle-runs-end-at-once", cancelIdle},
	{"cancel/claim-after-lost-lease-settles-cancelled", cancelAfterLostLease},
	{"cancel/ends-a-dead-workers-run", cancelDeadWorker},
	{"resume/failed-and-changed-only", resumeRules},
}

// cancelRunning: Cancel of a running run is a request: status, lease and
// key stay, Renew reports it, a repeat returns nil, and the pass's settle
// ends it cancelled; an ended run is refused with ErrRunEnded.
func cancelRunning(t *testing.T, h Harness) {
	f := newFixture(t, h)
	id := f.create(newRun("cr", "job-1"))[0]
	c := f.claimOne("cr", id)
	f.cancel("a running run", id, false, nil)
	r := f.get(id)
	if r.Status != journal.RunRunning || !r.CancelAsked {
		t.Fatalf("after the request: %s, asked %v; want running, asked", r.Status, r.CancelAsked)
	}
	if k, err := f.be.Get(f.ctx, workflow.RunRef{Flow: "cr", Key: "job-1"}); err != nil || k.ID != id {
		t.Fatalf("the key moved while the run runs: %v %v", k.ID, err)
	}
	asked, err := f.be.Renew(f.ctx, id, c.Lease, f.lease)
	if err != nil || !asked {
		t.Fatalf("renew: asked %v, %v; want the request reported", asked, err)
	}
	f.cancel("a running run that has the request", id, false, nil)
	f.settle(c, journal.Settlement{Status: journal.RunWaiting})
	f.wantStatus(id, journal.RunCancelled)
	f.cancel("a cancelled run", id, false, journal.ErrRunEnded)
	done := f.createRun("cr")
	f.done(f.claimOne("cr", done))
	f.cancel("a done run", done, false, journal.ErrRunEnded)
}

// cancelIdle: a queued, waiting, failed or changed run ends cancelled at
// once, by the cancel's own write.
func cancelIdle(t *testing.T, h Harness) {
	f := newFixture(t, h)
	queued := f.createRun("cf")
	f.cancel("a queued run", queued, true, nil)
	f.wantStatus(queued, journal.RunCancelled)
	for _, s := range []journal.RunStatus{journal.RunWaiting, journal.RunFailed, journal.RunChanged} {
		id := f.createRun("cf")
		f.settle(f.claimOne("cf", id), journal.Settlement{Status: s})
		f.wantStatus(id, s)
		f.cancel("a "+string(s)+" run", id, true, nil)
		f.wantStatus(id, journal.RunCancelled)
	}
}

// cancelAfterLostLease: a run asked to cancel whose pass died settles
// cancelled at the next claim, without running the body: the claim does not
// return it.
func cancelAfterLostLease(t *testing.T, h Harness) {
	f := newFixture(t, h)
	id := f.createRun("cl")
	f.claimOne("cl", id)
	f.cancel("a running run", id, false, nil)
	f.wait(f.lease + f.lease/4)
	if cs := f.claim("n2", 10, "cl"); len(cs) != 0 {
		t.Fatalf("the claim returned %d runs, want none: the cancelled run must not run", len(cs))
	}
	f.wantStatus(id, journal.RunCancelled)
}

// cancelDeadWorker: a run whose worker is dead ends with the cancel itself:
// no worker may ever claim its version again. Its old worker writes nothing.
func cancelDeadWorker(t *testing.T, h Harness) {
	f := newFixture(t, h)
	id := f.createRun("cd")
	old := f.claimOne("cd", id)
	f.wait(f.lease + f.lease/4)
	f.cancel("a run whose worker is dead", id, true, nil)
	f.wantStatus(id, journal.RunCancelled)
	f.wantLeaseLost("Settle", errOf(f.be.Settle(f.ctx, old.Lease, journal.Settlement{Run: id, Status: journal.RunDone})))
	f.wantLeaseLost("Put", f.be.Put(f.ctx, id, old.Lease, rec("late#0", journal.StatusDone)))
}

// resumeRules: a failed flow run and a changed run are due again as they stand, in
// the attempt and the generation they stopped in; a plain job and a run in any
// other status are ErrMisuse, an ended run ErrRunEnded.
func resumeRules(t *testing.T, h Harness) {
	f := newFixture(t, h)
	for _, s := range []journal.RunStatus{journal.RunFailed, journal.RunChanged} {
		id := f.createRun("rs")
		c := f.claimOne("rs", id)
		if err := f.be.Put(f.ctx, id, c.Lease, rec("step#0", journal.StatusDone)); err != nil {
			t.Fatal(err)
		}
		f.settle(c, journal.Settlement{Status: s})
		if _, err := f.be.Resume(f.ctx, id); err != nil {
			t.Fatalf("resume of a %s run: %v", s, err)
		}
		r := f.get(id)
		f.check("a resumed run", r, fact{"status", r.Status == journal.RunQueued}, fact{"attempt", r.Attempt == c.Row.Attempt},
			fact{"generation", r.Generation == c.Row.Generation && r.Instance == c.Row.Instance})
		c = f.claimOne("rs", id)
		if s, err := f.be.Snapshot(f.ctx, id); err != nil || len(s.Records) != 1 {
			t.Fatalf("resumed run: %d records, %v; want its record kept", len(s.Records), err)
		}
		f.done(c)
	}
	for _, s := range []journal.RunStatus{journal.RunFailed, journal.RunChanged} {
		job := f.createRun("rs")
		f.settle(f.claimOne("rs", job), journal.Settlement{Status: s})
		f.wantErr("resume of a "+string(s)+" plain job", errOf(f.be.Resume(f.ctx, job)), journal.ErrMisuse)
		f.wantStatus(job, s)
	}
	for _, s := range []journal.RunStatus{journal.RunQueued, journal.RunWaiting, journal.RunRunning} {
		flow := "rs-" + string(s) // of its own: no claim below takes the run
		id := f.createRun(flow)
		c := f.claimOne(flow, id)
		f.noErr("put", f.be.Put(f.ctx, id, c.Lease, rec("step#0", journal.StatusDone))) // a plain job is refused whatever its status
		switch s {
		case journal.RunQueued:
			f.settle(c, journal.Settlement{Abandon: true})
		case journal.RunWaiting:
			f.settle(c, journal.Settlement{Status: s})
		}
		f.wantErr("resume of a "+string(s)+" run", errOf(f.be.Resume(f.ctx, id)), journal.ErrMisuse)
		f.wantStatus(id, s)
	}
	done := f.createRun("rs")
	f.done(f.claimOne("rs", done))
	f.wantErr("resume of a done run", errOf(f.be.Resume(f.ctx, done)), journal.ErrRunEnded)
	gone := f.createRun("rs")
	c := f.claimOne("rs", gone)
	f.noErr("put", f.be.Put(f.ctx, gone, c.Lease, rec("step#0", journal.StatusDone)))
	f.settle(c, journal.Settlement{Status: journal.RunFailed})
	f.cancel("a failed run", gone, true, nil)
	f.wantErr("resume of a cancelled run", errOf(f.be.Resume(f.ctx, gone)), journal.ErrRunEnded)
	f.wantStatus(gone, journal.RunCancelled)
}
