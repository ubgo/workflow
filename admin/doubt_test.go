package admin

import (
	"testing"

	"github.com/ubgo/workflow/journal"
)

// A call says what its status leaves out, and only when there is something: a
// call that only reads, or that changes nothing outside, leaves no doubt.
func TestCallSaysItsDoubt(t *testing.T) {
	failed, done, running := journal.StatusFailed, journal.StatusDone, journal.StatusRunning
	for want, recs := range map[string][]journal.Record{
		"may have happened":             {{Status: failed}, {Status: failed, Definite: true, Unsure: true}},
		"may have happened twice":       {{Status: done, Definite: true, Unsure: true}},
		"an earlier try may have acted": {{Status: running, Unsure: true}},
		"": {{Status: done, Definite: true}, {Status: failed, Definite: true}, {Status: running},
			{Status: failed, ReadOnly: true}, {Status: done, Unsure: true, NoEffect: true}},
	} {
		for _, rec := range recs {
			rec.Kind = journal.KindDo
			if got := (&Admin{}).callOf(rec, nil).Doubt; got != want {
				t.Errorf("%+v: %q, want %q", rec, got, want)
			}
		}
	}
}
