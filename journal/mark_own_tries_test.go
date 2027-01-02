package journal_test

import (
	"testing"
	"time"

	"github.com/ubgo/workflow/journal"
)

// A run waits for the next try of a charge that sends no key. Somebody looks at the plan of a
// reset. Then the run makes one more try, and loses that answer too: a second charge may stand.
// For a child the mark of the plan changes with each try, and it has to for the run itself.
func TestTheMarkOfAPlanSeesATryOfTheRunItself(t *testing.T) {
	waits := func(tries int, more ...func(*journal.Record)) journal.View {
		r := journal.Record{Key: "charge#0", ID: "charge", Kind: journal.KindDo, Action: "charge", Status: journal.StatusRetry, Attempt: 1,
			Request: "i/charge~hA#0", Tries: tries, Unsure: tries > 1, Seq: 1, Started: time.Unix(1000, 0), WakeAt: time.Unix(1000+int64(tries)*60, 0)}
		for _, f := range more {
			f(&r)
		}
		return journal.View{Run: "r", Flow: "order", Status: journal.RunWaiting, Instance: "i", FirstInstance: "i", Generation: 1, Attempt: 1,
			Records: []journal.Record{r}}
	}
	mark := func(v journal.View) string {
		t.Helper()
		p, err := journal.PlanReset(v, journal.ResetRequest{From: "charge#0"}, nil)
		if err != nil || p.Mark == "" {
			t.Fatalf("setting: a run that waits can be reset: %v, mark %q", err, p.Mark)
		}
		return p.Mark
	}
	seen := mark(waits(1))
	if seen != mark(waits(1)) {
		t.Fatal("setting: the same run has the same mark")
	}
	if seen == mark(waits(2, func(r *journal.Record) { r.Status, r.Ended = journal.StatusDone, time.Unix(2000, 0) })) {
		t.Fatal("setting: a charge that is done has another mark")
	}
	if seen == mark(waits(2)) {
		t.Error("a second try of the charge, which may stand too, leaves the mark of the plan as it was")
	}
	polls := func(n int) func(*journal.Record) {
		return func(r *journal.Record) { r.Status, r.Snoozes = journal.StatusSnooze, n }
	}
	if seen != mark(waits(1, polls(1))) || seen != mark(waits(1, polls(2))) {
		t.Error("the call only asked to run later, and whoever looked at the plan has to look again")
	}
}
