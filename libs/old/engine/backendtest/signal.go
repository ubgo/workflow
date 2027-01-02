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
	{"signal/sent-while-the-pass-settles", signalBeside},
	{"signal/an-answer-counts-for-its-own-wait", signalAnswer},
	{"signal/one-dated-ahead-wakes-now", signalAhead},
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

// signalBeside: a signal and the settle of the pass that waits for it are written at one
// time. Whichever comes first, the run is due.
func signalBeside(t *testing.T, h Harness) {
	f := newFixture(t, h)
	for range 50 {
		id := f.createRun("sb")
		c := f.claimOne("sb", id)
		sent := make(chan error, 1)
		go func() {
			sent <- errOf(f.be.Deliver(f.ctx, id, journal.Record{ID: "ok", Output: []byte(`true`), DeliveryID: "d1"}))
		}()
		f.settle(c, journal.Settlement{Status: journal.RunWaiting, Waits: []journal.Waiting{{Kind: journal.KindWait, Key: "ok#0", Signal: "ok"}}})
		f.noErr("deliver", <-sent)
		f.wantStatus(id, journal.RunQueued)
		f.done(f.claimOne("sb", id))
	}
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

// signalAnswer: a signal with the delivery id of an answer to one wait
// (journal.AnswerID) is kept only while the run waits there, and before the deadline.
func signalAnswer(t *testing.T, h Harness) {
	f := newFixture(t, h)
	id := f.createRun("an")
	parks := func(w journal.Waiting) {
		t.Helper()
		f.settle(f.claimOne("an", id), journal.Settlement{Status: journal.RunWaiting, DueAt: w.Until, Waits: []journal.Waiting{w}})
	}
	answer := func(key string) error {
		row := f.get(id)
		return errOf(f.be.Deliver(f.ctx, id, journal.Record{ID: "ok", Output: []byte(`1`), DeliveryID: journal.AnswerID(row.Instance, row.Attempt, key)}))
	}
	kept := func(what string, want int) {
		t.Helper()
		if n := len(f.signals(id, "ok")); n != want {
			t.Fatalf("%s: the run has %d signals, want %d", what, n, want)
		}
	}
	f.wantErr("an answer to a run that waits for nothing yet", answer("ok#0"), journal.ErrNotWaiting)
	parks(journal.Waiting{Kind: journal.KindWait, Key: "ok#0", Signal: "ok"})
	f.wantErr("an answer to a wait that the run is not at", answer("ok#1"), journal.ErrNotWaiting)
	f.wantStatus(id, journal.RunWaiting)
	kept("after refused answers", 0)
	f.noErr("the answer to the wait", answer("ok#0"))
	f.wantStatus(id, journal.RunQueued)
	parks(journal.Waiting{Kind: journal.KindWait, Key: "ok#1", Signal: "ok", Until: f.now()})
	f.noErr("a second answer to the first wait", answer("ok#0"))
	f.wantErr("an answer at the deadline", answer("ok#1"), journal.ErrNotWaiting)
	f.wantStatus(id, journal.RunWaiting)
	kept("after one answer that counted", 1)
}

// signalAhead: a signal whose sender gave it a time an hour ahead makes the run due
// now. It neither waits for that hour nor puts off a deadline that comes before it.
func signalAhead(t *testing.T, h Harness) {
	for _, deadline := range []time.Duration{0, time.Minute} {
		f := newFixture(t, h)
		id := f.createRun("ahead")
		w := journal.Waiting{Kind: journal.KindWait, Key: "ok#0", Signal: "ok"}
		if deadline > 0 {
			w.Until = f.now().Add(deadline)
		}
		f.settle(f.claimOne("ahead", id), journal.Settlement{Status: journal.RunWaiting, DueAt: w.Until, Waits: []journal.Waiting{w}})
		at := f.now().Add(time.Hour)
		f.noErr("deliver", errOf(f.be.Deliver(f.ctx, id, journal.Record{ID: "ok", Output: []byte(`1`), At: at})))
		if n := len(f.claim("n1", 1, "ahead")); n != 1 {
			t.Fatalf("a wait with the deadline %v: a claim takes %d runs after the signal, want 1", deadline, n)
		}
		if got := f.signals(id, "ok"); len(got) != 1 || !got[0].At.Equal(at) {
			t.Fatalf("the kept signals %+v; want one with its sender's time %v", got, at)
		}
	}
}
