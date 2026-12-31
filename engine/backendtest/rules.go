package backendtest

import (
	"errors"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

func init() {
	register("create/existing-or-key-conflict", createExisting)
	register("create/library-key-holds-its-identity", createLibraryKey)
	register("cancel/running-is-a-request", cancelRunning)
	register("cancel/idle-runs-end-at-once", cancelIdle)
	register("cancel/claim-after-lost-lease-settles-cancelled", cancelAfterLostLease)
	register("operator/acquire-refusals", operatorRefusals)
	register("resume/failed-and-changed-only", resumeRules)
}

// only drops the status changes a write answered.
func only(_ []journal.Change, err error) error { return err }

// is fails the case unless err matches want.
func (f *fixture) is(what string, err, want error) {
	f.t.Helper()
	if !errors.Is(err, want) {
		f.t.Fatalf("%s: %v, want %v", what, err, want)
	}
}

// createOne creates one run and returns what Create says of it.
func (f *fixture) createOne(r backend.NewRun) (backend.Created, error) {
	cs, err := f.be.Create(f.ctx, r)
	if err != nil {
		return backend.Created{}, err
	}
	return cs[0], nil
}

// createExisting: an author's key that names a run returns it as Existing
// when the start input matches, and ErrKeyConflict when it does not.
func createExisting(t *testing.T, h Harness) {
	f := newFixture(t, h)
	first := f.create(newRun("k", "order-1"))[0]
	again := newRun("k", "order-1")
	c, err := f.createOne(again)
	if err != nil || !c.Existing || c.ID != first {
		t.Fatalf("same key, same input: %+v, %v; want run %s, Existing", c, err, first)
	}
	other := newRun("k", "order-1")
	other.Input, other.InputFP = []byte(`{"n":2}`), "sha256:other"
	_, err = f.createOne(other)
	f.is("same key, other input", err, journal.ErrKeyConflict)
}

// createLibraryKey: a key the library made compares no input, and is kept
// after its run ends: a repeated Create returns the ended run, never a new
// one.
func createLibraryKey(t *testing.T, h Harness) {
	f := newFixture(t, h)
	lib := func(fp string) backend.NewRun {
		r := newRun("lk", "tick:1")
		r.LibraryKey, r.InputFP, r.Input = true, fp, []byte(`{"fp":"`+fp+`"}`)
		return r
	}
	first := f.create(lib("sha256:a"))[0]
	c, err := f.createOne(lib("sha256:b"))
	if err != nil || !c.Existing || c.ID != first {
		t.Fatalf("library key, other input: %+v, %v; want run %s, Existing", c, err, first)
	}
	f.settle(f.claimOne("lk", first), journal.Settlement{Status: journal.RunDone, Output: []byte(`1`)})
	c, err = f.createOne(lib("sha256:c"))
	if err != nil || !c.Existing || c.ID != first || c.Status != journal.RunDone {
		t.Fatalf("library key after its run ended: %+v, %v; want run %s done, Existing", c, err, first)
	}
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
	f.status(id, journal.RunCancelled)
	f.cancel("a cancelled run", id, false, journal.ErrRunEnded)
	done := f.one("cr")
	f.settle(f.claimOne("cr", done), journal.Settlement{Status: journal.RunDone, Output: []byte(`1`)})
	f.cancel("a done run", done, false, journal.ErrRunEnded)
}

// cancel cancels a run and checks the answer: ended is true only when this
// call's own write ended the run, and false with any error.
func (f *fixture) cancel(what string, id workflow.RunID, ended bool, want error) {
	f.t.Helper()
	cs, err := f.be.Cancel(f.ctx, id)
	c, got := journal.ChangeOf(cs, id)
	if !errors.Is(err, want) {
		f.t.Fatalf("cancel of %s: %v, want %v", what, err, want)
	}
	if got != ended || got && c.Status != journal.RunCancelled {
		f.t.Fatalf("cancel of %s answered %+v; ended by it: want %v", what, cs, ended)
	}
}

// cancelIdle: a queued, waiting, failed or changed run ends cancelled at
// once, by the cancel's own write.
func cancelIdle(t *testing.T, h Harness) {
	f := newFixture(t, h)
	queued := f.one("cf")
	f.cancel("a queued run", queued, true, nil)
	f.status(queued, journal.RunCancelled)
	for _, s := range []journal.RunStatus{journal.RunWaiting, journal.RunFailed, journal.RunChanged} {
		id := f.one("cf")
		f.settle(f.claimOne("cf", id), journal.Settlement{Status: s})
		f.status(id, s)
		f.cancel("a "+string(s)+" run", id, true, nil)
		f.status(id, journal.RunCancelled)
	}
}

// cancelAfterLostLease: a run asked to cancel whose pass died settles
// cancelled at the next claim, without running the body: the claim does not
// return it.
func cancelAfterLostLease(t *testing.T, h Harness) {
	f := newExpiring(t, h)
	id := f.one("cl")
	f.claimOne("cl", id)
	f.cancel("a running run", id, false, nil)
	f.wait(f.lease + f.lease/4)
	if cs := f.claim("n2", 10, "cl"); len(cs) != 0 {
		t.Fatalf("the claim returned %d runs, want none: the cancelled run must not run", len(cs))
	}
	f.status(id, journal.RunCancelled)
}

// operatorRefusals: AcquireForOperator refuses a running run (ErrLeaseLost),
// a cancelled one (ErrRunEnded), and a done run whose key another live run
// holds now (ErrExists); a queued run is acquired.
func operatorRefusals(t *testing.T, h Harness) {
	f := newFixture(t, h)
	run := f.one("op")
	c := f.claimOne("op", run)
	_, err := f.be.AcquireForOperator(f.ctx, run)
	f.is("acquire of a running run", err, journal.ErrLeaseLost)
	f.settle(c, journal.Settlement{Status: journal.RunDone, Output: []byte(`1`)})

	gone := f.one("op")
	f.cancel("a queued run", gone, true, nil)
	_, err = f.be.AcquireForOperator(f.ctx, gone)
	f.is("acquire of a cancelled run", err, journal.ErrRunEnded)

	old := f.create(newRun("op", "acct-1"))[0]
	f.settle(f.claimOne("op", old), journal.Settlement{Status: journal.RunDone, Output: []byte(`1`)})
	next := f.create(newRun("op", "acct-1"))[0]
	if next == old {
		t.Fatalf("the ended run's key was not free: Create returned it again")
	}
	_, err = f.be.AcquireForOperator(f.ctx, old)
	f.is("acquire of a done run whose key another run holds", err, journal.ErrExists)

	if _, err := f.be.AcquireForOperator(f.ctx, next); err != nil {
		t.Fatalf("acquire of a queued run: %v", err)
	}
}

// resumeRules: a failed flow run and a changed run are due again as they
// stand; a plain job and a run in any other status are ErrMisuse,
// an ended run ErrRunEnded.
func resumeRules(t *testing.T, h Harness) {
	f := newFixture(t, h)
	for _, s := range []journal.RunStatus{journal.RunFailed, journal.RunChanged} {
		id := f.one("rs")
		c := f.claimOne("rs", id)
		if err := f.be.Put(f.ctx, id, c.Lease, rec("step#0", journal.StatusDone)); err != nil {
			t.Fatal(err)
		}
		f.settle(c, journal.Settlement{Status: s})
		if _, err := f.be.Resume(f.ctx, id); err != nil {
			t.Fatalf("resume of a %s run: %v", s, err)
		}
		f.status(id, journal.RunQueued)
		c = f.claimOne("rs", id)
		if s, err := f.be.Snapshot(f.ctx, id); err != nil || len(s.Records) != 1 {
			t.Fatalf("resumed run: %d records, %v; want its record kept", len(s.Records), err)
		}
		f.settle(c, journal.Settlement{Status: journal.RunDone, Output: []byte(`1`)})
	}
	for _, s := range []journal.RunStatus{journal.RunFailed, journal.RunChanged} {
		job := f.one("rs")
		f.settle(f.claimOne("rs", job), journal.Settlement{Status: s})
		f.is("resume of a "+string(s)+" plain job", only(f.be.Resume(f.ctx, job)), journal.ErrMisuse)
		f.status(job, s)
	}
	queued := f.one("rs-queued")
	f.is("resume of a queued run", only(f.be.Resume(f.ctx, queued)), journal.ErrMisuse)
	done := f.one("rs")
	f.settle(f.claimOne("rs", done), journal.Settlement{Status: journal.RunDone, Output: []byte(`1`)})
	f.is("resume of a done run", only(f.be.Resume(f.ctx, done)), journal.ErrRunEnded)
}
