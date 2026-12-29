package backendtest

import (
	"errors"
	"testing"

	"github.com/ubgo/workflow/journal"
)

func init() {
	register("journal/put-fenced-by-lease", journalPutFenced)
	register("journal/deliver-repeat-dropped", journalDeliverRepeat)
	register("journal/deliver-to-ended-run", journalDeliverEnded)
}

// journalPutFenced: a Put under the current lease is read back by Snapshot;
// one under no lease or another token saves nothing.
func journalPutFenced(t *testing.T, h Harness) {
	f := newFixture(t, h)
	id := f.one("j")
	c := f.claimOne("j", id)
	if err := f.be.Put(f.ctx, id, c.Lease, rec("a#0", journal.StatusDone)); err != nil {
		t.Fatal(err)
	}
	f.lost("Put", f.be.Put(f.ctx, id, journal.Lease{Token: c.Lease.Token + "x"}, rec("b#0", journal.StatusDone)))
	f.lost("Put", f.be.Put(f.ctx, id, journal.Lease{}, rec("c#0", journal.StatusDone)))
	s, err := f.be.Snapshot(f.ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if len(s.Records) != 1 || s.Records[0].Key != "a#0" {
		t.Fatalf("snapshot has %d records %v, want a#0 alone", len(s.Records), s.Records)
	}
}

// journalDeliverRepeat: a delivery id the run has keeps nothing the second
// time.
func journalDeliverRepeat(t *testing.T, h Harness) {
	f := newFixture(t, h)
	id := f.one("j")
	sig := journal.Record{ID: "approve", Output: []byte(`true`), DeliveryID: "d-1"}
	for range 3 {
		if _, err := f.be.Deliver(f.ctx, id, sig); err != nil {
			t.Fatal(err)
		}
	}
	s, err := f.be.Snapshot(f.ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if len(s.Records) != 1 {
		t.Fatalf("three deliveries of one id kept %d signals, want 1", len(s.Records))
	}
}

// journalDeliverEnded: a signal to a run that ended is refused.
func journalDeliverEnded(t *testing.T, h Harness) {
	f := newFixture(t, h)
	id := f.one("j")
	f.settle(f.claimOne("j", id), journal.Settlement{Status: journal.RunDone, Output: []byte(`1`)})
	_, err := f.be.Deliver(f.ctx, id, journal.Record{ID: "late", Output: []byte(`1`)})
	if !errors.Is(err, journal.ErrRunEnded) {
		t.Fatalf("deliver to a done run: %v, want ErrRunEnded", err)
	}
}
