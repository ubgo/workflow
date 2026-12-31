package backendtest

import (
	"testing"
	"time"

	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

func init() {
	register("settle/keeps-every-field", settleKeepsFields)
	register("settle/waits-until-its-time", settleDue)
	register("settle/give-back-with-a-delay", settleGiveBack)
	register("settle/retry-waits-for-its-time", settleRetry)
	register("settle/done-wins-over-a-cancel-request", settleDoneWins)
}

// settleKeepsFields: the row holds what each settlement gave it.
func settleKeepsFields(t *testing.T, h Harness) {
	f := newFixture(t, h)
	due := f.now().Add(time.Hour).Truncate(time.Microsecond)
	settled := func(s journal.Settlement) backend.RunRow {
		id := f.one("sk")
		f.settle(f.claimOne("sk", id), s)
		return f.get(id)
	}
	r := settled(journal.Settlement{Status: journal.RunDone, Output: []byte(`{"n":1}`), Codec: "json", Progress: []byte(`"all"`)})
	f.all("a done run", r, check{"status", r.Status == journal.RunDone}, check{"output", string(r.Output) == `{"n":1}` && r.OutputCodec == "json"},
		check{"progress", string(r.Progress) == `"all"`}, check{"end", !r.Ended.IsZero()}, check{"error", r.Err == nil})
	r = settled(journal.Settlement{Status: journal.RunFailed, Err: &journal.SavedError{Msg: "no", Code: "declined", Call: "charge#0"}})
	f.all("a failed run", r, check{"status", r.Status == journal.RunFailed}, check{"error", r.Err != nil && r.Err.Msg == "no" && r.Err.Code == "declined" && r.Err.Call == "charge#0"},
		check{"end", r.Ended.IsZero()})
	r = settled(journal.Settlement{Status: journal.RunChanged, Err: &journal.SavedError{Msg: "charge#0 is gone", Code: "changed"}})
	f.all("a changed run", r, check{"status", r.Status == journal.RunChanged}, check{"error", r.Err != nil && r.Err.Msg == "charge#0 is gone"},
		check{"ChangedBy", r.ChangedBy == ""})
	r = settled(journal.Settlement{Status: journal.RunWaiting, DueAt: due, Waits: []journal.Waiting{{Kind: journal.KindSleep, Key: "nap#0", Until: due}}})
	f.all("a waiting run", r, check{"status", r.Status == journal.RunWaiting}, check{"due time", r.DueAt.Equal(due)},
		check{"waits", len(r.Waits) == 1 && r.Waits[0].Key == "nap#0" && r.Waits[0].Until.Equal(due)})
}

// settleDue: a run that waits until a time is claimed then and not before,
// also when the time is the deadline of a wait for a signal.
func settleDue(t *testing.T, h Harness) {
	f := newFixture(t, h)
	wait := 2 * time.Second
	id := f.one("sd")
	due := f.now().Add(wait).Truncate(time.Microsecond)
	f.settle(f.claimOne("sd", id), journal.Settlement{Status: journal.RunWaiting, DueAt: due,
		Waits: []journal.Waiting{{Kind: journal.KindWait, Key: "ok#0", Signal: "ok", Until: due}}})
	if cs := f.claim("n1", 10, "sd"); len(cs) != 0 {
		t.Fatal("claim took a run that waits until a later time")
	}
	f.wait(wait)
	f.claimOne("sd", id)
}

// settleGiveBack: a run given back with a due time is claimed then and not
// before; a signal does not make it due sooner, and since nobody died none of
// its calls counts a reclaim. One with no due time is due now.
func settleGiveBack(t *testing.T, h Harness) {
	f := newFixture(t, h)
	wait := 2 * time.Second
	id := f.one("gd")
	c := f.claimOne("gd", id)
	f.no("put", f.be.Put(f.ctx, id, c.Lease, rec("charge#0", journal.StatusRunning)))
	f.settle(c, journal.Settlement{Abandon: true})
	c = f.claimOne("gd", id)
	f.settle(c, journal.Settlement{Abandon: true, DueAt: f.now().Add(wait)})
	early := func(when string) {
		t.Helper()
		if cs := f.claim("n1", 10, "gd"); len(cs) != 0 {
			t.Fatalf("%s: claim took a run given back until a later time", when)
		}
	}
	early("at once")
	f.no("deliver", only(f.be.Deliver(f.ctx, id, journal.Record{ID: "ok", Output: []byte(`1`)})))
	early("after a signal")
	f.wait(wait)
	f.claimOne("gd", id)
	for _, r := range f.records(id) {
		if r.Key == "charge#0" && r.Reclaims != 0 {
			t.Fatalf("a call of a run given back counts %d reclaims, want 0", r.Reclaims)
		}
	}
}

// settleRetry: a job between tries is due at its next try, and a signal does
// not make it due sooner.
func settleRetry(t *testing.T, h Harness) {
	f := newFixture(t, h)
	wait := 2 * time.Second
	id := f.one("sr")
	f.settle(f.claimOne("sr", id), journal.Settlement{Status: journal.RunQueued, DueAt: f.now().Add(wait), BodyTries: 1, BodyErr: &journal.SavedError{Msg: "no"}})
	f.no("deliver", only(f.be.Deliver(f.ctx, id, journal.Record{ID: "ok", Output: []byte(`1`)})))
	if cs := f.claim("n1", 10, "sr"); len(cs) != 0 {
		t.Fatal("claim took a job before its next try is due")
	}
	f.wait(wait)
	f.claimOne("sr", id)
}

// settleDoneWins: a run asked to cancel while its pass finished is done: its
// work happened, and its result is kept.
func settleDoneWins(t *testing.T, h Harness) {
	f := newFixture(t, h)
	id := f.one("dw")
	c := f.claimOne("dw", id)
	f.cancel("a running run", id, false, nil)
	f.done(c)
	if r := f.get(id); r.Status != journal.RunDone || string(r.Output) != "1" || r.CancelAsked {
		t.Fatalf("a pass that finished under a cancel request left the run %s with output %s, asked %v; want done with 1", r.Status, r.Output, r.CancelAsked)
	}
}
