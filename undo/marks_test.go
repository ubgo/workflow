package undo

import (
	"math/rand/v2"
	"testing"

	"github.com/ubgo/workflow/journal"
)

// Whatever the marks on an effect say and its compensations did, undo and the
// journal agree on whether it was given back, an operator's word on a
// compensation that answered otherwise since included.
func TestCompensationsAgreeWithTheJournal(t *testing.T) {
	rnd := rand.New(rand.NewPCG(7, 9))
	outcomes := []journal.Undone{journal.UndoneDone, journal.UndoneUnknown, journal.UndoneSettled}
	seen := map[journal.Undone]int{}
	takenBack := 0
	for range 20000 {
		const now = 2
		effect := journal.Record{Key: "charge#0", ID: "charge", Kind: journal.KindDo, Action: "charge", Request: "i/charge", Keyed: true,
			Status: journal.StatusDone, Definite: true, Attempt: 1, Seq: 1}
		recs := []journal.Record{effect}
		for n, key := range []string{"refund#0", "refund2#0"} {
			req := "i/" + key
			if rnd.IntN(2) == 0 {
				m := journal.Compensation{By: key, Request: req, Attempt: 1 + rnd.IntN(now), Outcome: outcomes[rnd.IntN(3)]}
				if m.Outcome == journal.UndoneSettled {
					m.Was = outcomes[rnd.IntN(2)]
				}
				recs[0].Compensation = append(recs[0].Compensation, m)
			}
			if rnd.IntN(3) > 0 { // it is there in the current attempt
				c := journal.Record{Key: key, ID: key, Kind: journal.KindDo, Action: "refund", Request: req, Keyed: true, Compensates: "charge#0", Attempt: now, Seq: int64(2 + n)}
				switch rnd.IntN(3) {
				case 0:
					c.Status, c.Definite = journal.StatusDone, true
				case 1:
					c.Status = journal.StatusFailed
				case 2:
					c.Status, c.Definite = journal.StatusFailed, true
				}
				recs = append(recs, c)
			}
		}
		v := journal.View{Run: "r", Status: journal.RunFailed, Instance: "i", Generation: 1, Attempt: now, Records: recs}
		state := compensations(records(v))[0]
		seen[state]++
		givenBack := false
		for _, s := range v.Stands() {
			if s.Record.Key == "charge#0" {
				givenBack = s.GivenBack
			}
		}
		if givenBack != (state == journal.UndoneDone) {
			t.Fatalf("given back: %v, undo says %q\nmarks %+v\nrecords %+v", givenBack, state, recs[0].Compensation, recs[1:])
		}
		for _, m := range recs[0].Compensation {
			if m.Outcome == journal.UndoneSettled && state != none {
				takenBack++
			}
		}
	}
	if len(seen) != 3 || takenBack == 0 {
		t.Fatalf("too little was tried: %v, %d", seen, takenBack)
	}
}
