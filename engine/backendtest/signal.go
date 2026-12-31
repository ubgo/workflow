package backendtest

import (
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

var signalCases = []testCase{
	{"signal/race-sets-the-wake-flag", signalRace},
	{"signal/no-signal-stays-waiting", signalQuiet},
	{"signal/is-stamped-when-it-is-kept", signalStamped},
}

// SignalRace checks that a signal which arrives while a pass is about to wait
// for it is not lost. A pass reads the journal of its run and finds no signal;
// then deliver runs; then the pass settles as waiting for that signal. The run
// must be due at once. A backend that does not notice the signal at the settle
// leaves the run waiting for ever.
//
// Suite runs it with a deliver on the same backend. Call it from your own test
// with a deliver that sends the signal another way, for example through a second
// connection or another process: deliver gets the run that waits, and calls
// Driver.Deliver or its own code.
func SignalRace(t *testing.T, h Harness, deliver func(f Driver, run workflow.RunID)) {
	f := newFixture(t, h)
	id := f.createRun("sig")
	c := f.claimOne("sig", id)
	if s, err := f.be.Snapshot(f.ctx, id); err != nil || len(s.Records) != 0 { // the pass's last read
		t.Fatalf("snapshot: %v %v", s.Records, err)
	}
	deliver(Driver{f}, id) // lands between the read and the settle
	f.settle(c, journal.Settlement{Status: journal.RunWaiting, Waits: []journal.Waiting{{Kind: journal.KindWait, Key: "ok#0", Signal: "ok"}}})
	f.wantStatus(id, journal.RunQueued)
	again := f.claimOne("sig", id)
	s, err := f.be.Snapshot(f.ctx, id)
	if err != nil || len(s.Records) != 1 || s.Records[0].ID != "ok" {
		t.Fatalf("the next pass reads %v, %v; want the signal ok", s.Records, err)
	}
	f.done(again)
}

// Driver is the backend of the case, as the deliver function of SignalRace gets
// it.
type Driver struct{ f *fixture }

// Deliver sends the run a signal of the given name through the backend of the
// case. Use it when deliver has no way of its own to send one.
func (d Driver) Deliver(run workflow.RunID, name string) error {
	return errOf(d.f.be.Deliver(d.f.ctx, run, journal.Record{ID: name, Output: []byte(`true`), DeliveryID: "race-" + name}))
}

// signalRace: a signal that arrives between the read of a pass and its settle
// makes the run due at once.
func signalRace(t *testing.T, h Harness) {
	SignalRace(t, h, func(d Driver, run workflow.RunID) {
		if err := d.Deliver(run, "ok"); err != nil {
			t.Fatal(err)
		}
	})
}

// signalQuiet: with no signal the same settle leaves the run waiting and no
// claim takes it, so signalRace's due run is the wake flag's doing.
func signalQuiet(t *testing.T, h Harness) {
	f := newFixture(t, h)
	id := f.createRun("sig")
	c := f.claimOne("sig", id)
	f.settle(c, journal.Settlement{Status: journal.RunWaiting, Waits: []journal.Waiting{{Kind: journal.KindWait, Key: "ok#0", Signal: "ok"}}})
	f.wantStatus(id, journal.RunWaiting)
	if cs := f.claim("n1", 10, "sig"); len(cs) != 0 {
		t.Fatalf("a run waiting on a signal was claimed")
	}
	if _, err := f.be.Deliver(f.ctx, id, journal.Record{ID: "ok", Output: []byte(`true`)}); err != nil {
		t.Fatal(err)
	}
	f.claimOne("sig", id)
}

// signalStamped: a signal that brings no time of its own gets the time at which
// the backend keeps it, by the clock of the backend.
func signalStamped(t *testing.T, h Harness) {
	f := newFixture(t, h)
	id := f.createRun("ss")
	before := f.now()
	f.wait(10 * time.Millisecond)
	f.noErr("deliver", errOf(f.be.Deliver(f.ctx, id, journal.Record{ID: "go", Output: []byte(`1`), DeliveryID: "d1"})))
	got := f.signals(id, "go")
	if len(got) != 1 || !got[0].At.After(before) || got[0].At.After(f.now()) {
		t.Fatalf("the kept signals %+v; want one, stamped between %v and now", got, before)
	}
}
