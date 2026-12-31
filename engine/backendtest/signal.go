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

// SignalRace is the interleaving the signal-race cases drive: the pass has
// read its journal (Snapshot) and found no signal, then deliver runs, then
// the pass settles waiting on that signal. A backend is right when the run
// ends up due at once; one that loses the wake flag leaves it waiting for
// ever. A backend's own test may call it with a deliver that goes through
// another connection or process.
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
	f.settle(again, journal.Settlement{Status: journal.RunDone, Output: []byte(`1`)})
}

// Driver is what a SignalRace hook gets: the case's backend.
type Driver struct{ f *fixture }

// Deliver delivers a signal to the run through the case's backend.
func (d Driver) Deliver(run workflow.RunID, name string) error {
	return errOf(d.f.be.Deliver(d.f.ctx, run, journal.Record{ID: name, Output: []byte(`true`), DeliveryID: "race-" + name}))
}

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

// signalStamped: a signal with no time of its own arrives when the backend
// keeps it, by the backend's clock (design 6.5).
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
