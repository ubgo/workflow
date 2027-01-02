package backendtest

import (
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

var operatorCases = []testCase{
	{"operator/acquire-refusals", operatorRefusals},
	{"operator/holds-the-key-of-a-done-run", operatorKey},
	{"operator/a-cancelled-run-it-holds-frees-the-key", operatorCancelled},
	{"operator/lease-ends-by-itself", operatorLeaseEnds},
	{"operator/late-writes-are-refused", operatorLate},
	{"operator/held-run-is-not-claimed", operatorNotClaimed},
	{"operator/give-back-leaves-the-run-as-it-was", operatorGiveBack},
	{"operator/older-run-of-a-free-key", operatorOlder},
	{"operator/a-dead-ones-key-is-free-for-another-run", operatorDeadKey},
	{"operator/a-dead-ones-run-goes-alone", operatorDeadPruned},
}

// pastOperatorLease is longer than the lease of an operator, which is five
// minutes.
const pastOperatorLease = 6 * time.Minute

// operatorRefusals: AcquireForOperator refuses a running run (ErrLeaseLost),
// a cancelled one (ErrRunEnded), and a done run whose key another live run
// holds now (ErrExists); a queued run is acquired.
func operatorRefusals(t *testing.T, h Harness) {
	f := newFixture(t, h)
	run := f.createRun("op")
	c := f.claimOne("op", run)
	_, err := f.be.AcquireForOperator(f.ctx, run)
	f.wantErr("acquire of a running run", err, journal.ErrLeaseLost)
	f.done(c)

	gone := f.createRun("op")
	f.cancel("a queued run", gone, true, nil)
	_, err = f.be.AcquireForOperator(f.ctx, gone)
	f.wantErr("acquire of a cancelled run", err, journal.ErrRunEnded)

	old := f.create(newRun("op", "acct-1"))[0]
	f.done(f.claimOne("op", old))
	next := f.create(newRun("op", "acct-1"))[0]
	if next == old {
		t.Fatalf("the ended run's key was not free: Create returned it again")
	}
	_, err = f.be.AcquireForOperator(f.ctx, old)
	f.wantErr("acquire of a done run whose key another run holds", err, journal.ErrExists)

	if _, err := f.be.AcquireForOperator(f.ctx, next); err != nil {
		t.Fatalf("acquire of a queued run: %v", err)
	}
}

// operatorKey: an operator that took a done run holds its key, so a start of
// the key finds that run, compared by its input, and the reset leaves one live
// run of the key.
func operatorKey(t *testing.T, h Harness) {
	f := newFixture(t, h)
	id := f.create(newRun("ok", "order-1"))[0]
	f.done(f.claimOne("ok", id))
	lease := f.operatorLease(id)
	c, err := f.tryCreate(newRun("ok", "order-1"))
	if err != nil || !c.Existing || c.ID != id {
		t.Fatalf("a start of a key an operator holds: %+v, %v; want the held run %s", c, err, id)
	}
	other := newRun("ok", "order-1")
	other.Input, other.InputFP = []byte(`{"n":2}`), "sha256:other"
	_, err = f.tryCreate(other)
	f.wantErr("a start of a held key with another input", err, journal.ErrKeyConflict)
	f.noErr("reset", errOf(f.be.Reset(f.ctx, id, lease, journal.ResetRequest{From: journal.FromBody})))
	if c, err := f.tryCreate(newRun("ok", "order-1")); err != nil || c.ID != id || c.Status != journal.RunQueued {
		t.Fatalf("a start of the key after the reset: %+v, %v; want run %s, queued", c, err, id)
	}
	f.claimOne("ok", id)
}

// operatorCancelled: a run cancelled while an operator holds it has ended, so
// its key is free at once: only a done run's key is held for a reset. And the operator
// writes nothing any more: a reset would bring it back beside the new run of its key.
func operatorCancelled(t *testing.T, h Harness) {
	f := newFixture(t, h)
	id := f.create(newRun("oc", "order-1"))[0]
	l := f.operatorLease(id)
	f.cancel("a run an operator holds", id, true, nil)
	if c, err := f.tryCreate(newRun("oc", "order-1")); err != nil || c.Existing || c.ID == id {
		t.Fatalf("a start of the cancelled run's key: %+v, %v; want a new run", c, err)
	}
	f.wantLeaseLost("Reset", errOf(f.be.Reset(f.ctx, id, l, journal.ResetRequest{From: journal.FromBody})))
	f.wantStatus(id, journal.RunCancelled)
}

// operatorLeaseEnds: an operator that never came back holds nothing after its
// lease: the key of a done run is free again, another operator may take the run,
// and the late reset makes no second live run of the key.
func operatorLeaseEnds(t *testing.T, h Harness) {
	f := newFixture(t, h)
	id := f.create(newRun("oe", "order-1"))[0]
	f.done(f.claimOne("oe", id))
	late := f.operatorLease(id)
	_, err := f.be.AcquireForOperator(f.ctx, id)
	f.wantErr("a second operator while the first holds the run", err, journal.ErrLeaseLost)
	f.wait(pastOperatorLease)
	next, err := f.tryCreate(newRun("oe", "order-1"))
	if err != nil || next.Existing || next.ID == id {
		t.Fatalf("a start of the key after the operator's lease ended: %+v, %v; want a new run", next, err)
	}
	f.wantLeaseLost("Reset", errOf(f.be.Reset(f.ctx, id, late, journal.ResetRequest{From: journal.FromBody})))
	f.wantStatus(id, journal.RunDone)
	f.claimOne("oe", next.ID)

	other := f.createRun("oe2")
	f.operatorLease(other)
	f.wait(pastOperatorLease)
	f.operatorLease(other)
}

// operatorLate: every write under an operator lease that has ended is refused
// and changes nothing, though nobody else took the run since.
func operatorLate(t *testing.T, h Harness) {
	writes := map[string]func(f *fixture, id workflow.RunID, l journal.Lease) error{
		"Put": func(f *fixture, id workflow.RunID, l journal.Lease) error {
			return f.be.Put(f.ctx, id, l, rec("late#0", journal.StatusDone))
		},
		"Reset": func(f *fixture, id workflow.RunID, l journal.Lease) error {
			return errOf(f.be.Reset(f.ctx, id, l, journal.ResetRequest{From: journal.FromStart}))
		},
		"Settle cancelled": func(f *fixture, id workflow.RunID, l journal.Lease) error {
			return errOf(f.be.Settle(f.ctx, l, journal.Settlement{Run: id, Status: journal.RunCancelled}))
		},
		"a give-back": func(f *fixture, id workflow.RunID, l journal.Lease) error {
			return errOf(f.be.Settle(f.ctx, l, journal.Settlement{Run: id, Abandon: true}))
		},
	}
	for what, write := range writes {
		t.Run(what, func(t *testing.T) {
			f := newFixture(t, h)
			id := f.createRun("ol")
			c := f.claimOne("ol", id)
			f.noErr("put", f.be.Put(f.ctx, id, c.Lease, rec("a#0", journal.StatusDone)))
			f.settle(c, journal.Settlement{Status: journal.RunFailed})
			lease := f.operatorLease(id)
			f.wait(pastOperatorLease)
			f.wantLeaseLost(what, write(f, id, lease))
			if r := f.get(id); r.Status != journal.RunFailed || r.Attempt != 1 || r.Records != 1 {
				t.Fatalf("%s under an ended operator lease left the run %s at attempt %d with %d records, want failed at 1 with 1", what, r.Status, r.Attempt, r.Records)
			}
		})
	}
}

// operatorNotClaimed: no claim takes a run an operator holds, queued or waiting,
// though it is due. After the lease the run is as it was: one that is due is
// claimed, and one due tomorrow is not.
func operatorNotClaimed(t *testing.T, h Harness) {
	f := newFixture(t, h)
	queued, waiting := f.createRun("on"), f.createRun("on")
	delayed := newRun("on", "")
	delayed.DueAt = f.now().Add(24 * time.Hour)
	f.create(delayed)
	for _, c := range f.claim("n1", 10, "on") {
		if c.Row.ID == waiting {
			f.settle(c, journal.Settlement{Status: journal.RunWaiting, DueAt: f.now()})
		} else {
			f.settle(c, journal.Settlement{Abandon: true})
		}
	}
	for _, id := range []workflow.RunID{queued, waiting, delayed.ID} {
		f.operatorLease(id)
	}
	if cs := f.claim("n1", 10, "on"); len(cs) != 0 {
		t.Fatalf("claim took %v, which an operator holds", ids(cs))
	}
	f.wait(pastOperatorLease)
	cs := f.claim("n1", 10, "on")
	for _, c := range cs {
		if c.Row.ID == delayed.ID {
			t.Fatalf("a run due %v was claimed at %v, when an operator's lease on it ended", delayed.DueAt, f.now())
		}
	}
	if len(cs) != 2 {
		t.Fatalf("after the operator leases ended claim took %v, want the two due runs", ids(cs))
	}
}

// operatorGiveBack: an operator that changes nothing gives the run back as it
// was, whatever its status, and its lease is over.
func operatorGiveBack(t *testing.T, h Harness) {
	f := newFixture(t, h)
	due := f.now().Add(time.Hour).Truncate(time.Microsecond)
	naps := []journal.Waiting{{Kind: journal.KindSleep, Key: "nap#0", Until: due}}
	for _, s := range []journal.Settlement{
		{Status: journal.RunWaiting, DueAt: due, Waits: naps},
		{Status: journal.RunQueued, DueAt: due, BodyTries: 1},
		{Status: journal.RunFailed, Err: &journal.SavedError{Msg: "no", Code: "declined"}},
		{Status: journal.RunChanged},
		{Status: journal.RunDone, Output: []byte(`1`)},
	} {
		id := f.createRun("gb")
		f.settle(f.claimOne("gb", id), s)
		was := f.get(id)
		lease := f.operatorLease(id)
		f.noErr("give back", errOf(f.be.Settle(f.ctx, lease, journal.Settlement{Run: id, Abandon: true})))
		is := f.get(id)
		if is.Status != was.Status || !is.DueAt.Equal(was.DueAt) || is.Attempt != was.Attempt || !is.Ended.Equal(was.Ended) {
			t.Fatalf("a %s run given back by an operator: %+v, was %+v", s.Status, is, was)
		}
		sameWaits := slices.EqualFunc(is.Waits, s.Waits, func(a, b journal.Waiting) bool { return a.Kind == b.Kind && a.Key == b.Key && a.Until.Equal(b.Until) })
		f.check("a run given back by an operator", is, fact{"tries", is.BodyTries == s.BodyTries},
			fact{"output", string(is.Output) == string(s.Output)}, fact{"error", reflect.DeepEqual(is.Err, s.Err)}, fact{"waits", sameWaits})
		f.wantLeaseLost("Reset", errOf(f.be.Reset(f.ctx, id, lease, journal.ResetRequest{From: journal.FromBody})))
		if cs := f.claim("n1", 10, "gb"); len(cs) != 0 {
			t.Fatalf("a %s run given back by an operator was claimed", s.Status)
		}
	}
	id := f.createRun("gb")
	f.noErr("give back", errOf(f.be.Settle(f.ctx, f.operatorLease(id), journal.Settlement{Run: id, Abandon: true})))
	f.claimOne("gb", id)
}

// deadOperator makes two done runs of one key, a minute apart, and lets an operator take
// the older one and never come back. between is a time after the end of the first.
func (f *fixture) deadOperator(flow string) (older, later workflow.RunID, between time.Time) {
	f.t.Helper()
	older = f.create(newRun(flow, "order-1"))[0]
	f.done(f.claimOne(flow, older))
	f.wait(30 * time.Second)
	between = f.now()
	f.wait(30 * time.Second)
	later = f.create(newRun(flow, "order-1"))[0]
	f.done(f.claimOne(flow, later))
	f.operatorLease(older)
	_, err := f.be.AcquireForOperator(f.ctx, later)
	f.wantErr("acquire of the later run while an operator holds the older one", err, journal.ErrExists)
	f.wait(pastOperatorLease)
	return older, later, between
}

// operatorDeadKey: an operator died while it held a done run. After its lease another
// run of the key can be taken and reset, and is the one the key names.
func operatorDeadKey(t *testing.T, h Harness) {
	f := newFixture(t, h)
	older, later, _ := f.deadOperator("od")
	f.noErr("reset of the later run", errOf(f.be.Reset(f.ctx, later, f.operatorLease(later), journal.ResetRequest{From: journal.FromBody})))
	if r, err := f.be.Get(f.ctx, workflow.RunRef{Flow: "od", Key: "order-1"}); err != nil || r.ID != later {
		t.Fatalf("the key names run %s (%v), want the reset run %s", r.ID, err, later)
	}
	_, err := f.be.AcquireForOperator(f.ctx, older)
	f.wantErr("acquire of the older run, whose key the reset run holds", err, journal.ErrExists)
	f.claimOne("od", later)
}

// operatorDeadPruned: the run that a dead operator held is the older one of its key. A
// prune that takes it alone leaves the key with the later run.
func operatorDeadPruned(t *testing.T, h Harness) {
	f := newFixture(t, h)
	older, later, between := f.deadOperator("op")
	n, err := f.pruner().Prune(f.ctx, backend.PruneRequest{Before: between, N: 10})
	if err != nil || n != 1 {
		t.Fatalf("the prune took %d runs, %v; want the older one", n, err)
	}
	f.wantGone("the older run", workflow.RunRef{ID: older})
	if r, err := f.be.Get(f.ctx, workflow.RunRef{Flow: "op", Key: "order-1"}); err != nil || r.ID != later {
		t.Fatalf("the key names run %q (%v), want the later one %s, which is there", r.ID, err, later)
	}
	if n := f.prune(10); n != 1 {
		t.Fatalf("the second prune took %d runs, want the later one", n)
	}
	f.wantGone("the key", workflow.RunRef{Flow: "op", Key: "order-1"})
}

// operatorOlder: a done run may be taken for a reset when a later run of its
// key has ended too: no live run holds the key.
func operatorOlder(t *testing.T, h Harness) {
	f := newFixture(t, h)
	run := func(keep bool) workflow.RunID {
		t.Helper()
		nr := newRun("oo", "order-1")
		nr.KeepKey = keep
		id := f.create(nr)[0]
		f.done(f.claimOne("oo", id))
		f.wait(time.Second) // the next one is newer: of two that one instant made, nobody can say it
		return id
	}
	old, later := run(false), run(false)
	if old == later {
		t.Fatal("the ended run's key was not free")
	}
	f.noErr("reset of the older run", errOf(f.be.Reset(f.ctx, old, f.operatorLease(old), journal.ResetRequest{From: journal.FromBody})))
	if r, err := f.be.Get(f.ctx, workflow.RunRef{Flow: "oo", Key: "order-1"}); err != nil || r.ID != old {
		t.Fatalf("the key names run %s (%v), want the reset run %s", r.ID, err, old)
	}
	if _, err := f.be.AcquireForOperator(f.ctx, later); !errors.Is(err, journal.ErrExists) {
		t.Fatalf("acquire of a done run whose key the reset run holds: %v, want ErrExists", err)
	}
	f.done(f.claimOne("oo", old))
	if r, err := f.be.Get(f.ctx, workflow.RunRef{Flow: "oo", Key: "order-1"}); err != nil || r.ID != later {
		t.Fatalf("the free key names run %s (%v), want its newest run %s and not the one that was reset", r.ID, err, later)
	}
	run(true) // it keeps the key for good
	if _, err := f.be.AcquireForOperator(f.ctx, old); !errors.Is(err, journal.ErrExists) {
		t.Fatalf("acquire of a done run whose key a kept run holds: %v, want ErrExists", err)
	}
}
