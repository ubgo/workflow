package backendtest

import (
	"fmt"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

var journalCases = []testCase{
	{"journal/put-fenced-by-lease", journalPutFenced},
	{"journal/put-all-or-none", journalPutAll},
	{"journal/records-in-order-inputs-apart", journalRecords},
	{"journal/deliver-repeat-dropped", journalDeliverRepeat},
	{"journal/signal-to-a-stopped-run", journalDeliverStopped},
	{"journal/deliver-to-ended-run", journalDeliverEnded},
	{"view/whole-run", viewWhole},
	{"view/a-long-history-is-said-once", viewLongHistory},
}

// journalPutFenced: a Put under the current lease is read back by Snapshot;
// one under no lease or another token saves nothing.
func journalPutFenced(t *testing.T, h Harness) {
	f := newFixture(t, h)
	id := f.createRun("j")
	c := f.claimOne("j", id)
	if err := f.be.Put(f.ctx, id, c.Lease, rec("a#0", journal.StatusDone)); err != nil {
		t.Fatal(err)
	}
	f.wantLeaseLost("Put", f.be.Put(f.ctx, id, journal.Lease{Token: c.Lease.Token + "x"}, rec("b#0", journal.StatusDone)))
	f.wantLeaseLost("Put", f.be.Put(f.ctx, id, journal.Lease{}, rec("c#0", journal.StatusDone)))
	s, err := f.be.Snapshot(f.ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if len(s.Records) != 1 || s.Records[0].Key != "a#0" {
		t.Fatalf("snapshot has %d records %v, want a#0 alone", len(s.Records), s.Records)
	}
}

// journalPutAll: a Put saves every record or none. Here one of them takes a
// signal that was withdrawn after the pass read it (the end of a failed child,
// taken back by a resume), so the whole Put is refused.
func journalPutAll(t *testing.T, h Harness) {
	f := newFixture(t, h)
	id := f.createRun("pa")
	c := f.claimOne("pa", id)
	took := rec("ok#0", journal.StatusDone)
	took.Kind, took.Took = journal.KindWait, journal.SignalKey("ok", 0)
	err := f.be.Put(f.ctx, id, c.Lease, rec("a#0", journal.StatusDone), took)
	f.wantLeaseLost("Put", err)
	f.wantErr("Put", err, journal.ErrWithdrawn)
	if recs := f.records(id); len(recs) != 0 {
		t.Fatalf("a refused Put saved %+v", recs)
	}
}

// journalRecords: Snapshot returns the current records and signals in the order
// the store first kept them. A record saved again keeps its first place. The
// records come without their inputs; Input reads that of one record.
func journalRecords(t *testing.T, h Harness) {
	f := newFixture(t, h)
	id := f.createRun("jr")
	c := f.claimOne("jr", id)
	b := rec("b#0", journal.StatusRunning)
	b.Input = []byte(`{"n":1}`)
	f.noErr("put", f.be.Put(f.ctx, id, c.Lease, b))
	f.noErr("deliver", errOf(f.be.Deliver(f.ctx, id, journal.Record{ID: "go", Output: []byte(`1`)})))
	f.noErr("put", f.be.Put(f.ctx, id, c.Lease, rec("a#0", journal.StatusDone)))
	b.Status, b.Input, b.Output, b.Tries = journal.StatusDone, nil, []byte(`2`), 1
	f.noErr("put", f.be.Put(f.ctx, id, c.Lease, b))
	recs := f.records(id)
	if len(recs) != 3 || recs[0].Key != "b#0" || recs[1].ID != "go" || recs[2].Key != "a#0" {
		t.Fatalf("the records read %+v, want b#0, the signal, a#0", recs)
	}
	if r := recs[0]; r.Status != journal.StatusDone || string(r.Output) != "2" || r.Tries != 1 || r.Input != nil {
		t.Fatalf("the record saved again reads %+v, want done with output 2 and no input", r)
	}
	if recs[1].At.IsZero() || recs[1].At.After(f.now()) {
		t.Fatalf("the signal was kept at %v, want the backend's time of the delivery", recs[1].At)
	}
	if in, err := f.be.Input(f.ctx, id, "b#0"); err != nil || string(in) != `{"n":1}` {
		t.Fatalf("the input of b#0 is %s, %v; want what its first save gave", in, err)
	}
	_, err := f.be.Input(f.ctx, id, "missing#0")
	f.wantErr("the input of an unknown record", err, journal.ErrNotFound)
}

// journalDeliverRepeat: a delivery id the run has keeps nothing the second
// time.
func journalDeliverRepeat(t *testing.T, h Harness) {
	f := newFixture(t, h)
	id := f.createRun("j")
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

// journalDeliverStopped: a failed or changed run keeps a signal without waking
// up. When a resume makes the run due, its pass reads the signal.
func journalDeliverStopped(t *testing.T, h Harness) {
	f := newFixture(t, h)
	for _, s := range []journal.RunStatus{journal.RunFailed, journal.RunChanged} {
		id := f.createRun("ds")
		c := f.claimOne("ds", id)
		f.noErr("put", f.be.Put(f.ctx, id, c.Lease, rec("a#0", journal.StatusDone)))
		f.settle(c, journal.Settlement{Status: s})
		f.noErr("deliver", errOf(f.be.Deliver(f.ctx, id, journal.Record{ID: "ok", Output: []byte(`1`)})))
		f.wantStatus(id, s)
		f.noErr("resume", errOf(f.be.Resume(f.ctx, id)))
		c = f.claimOne("ds", id)
		if len(f.signals(id, "ok")) != 1 {
			t.Fatalf("a %s run lost the signal sent to it", s)
		}
		f.done(c)
	}
}

// journalDeliverEnded: a signal to a run that ended is refused.
func journalDeliverEnded(t *testing.T, h Harness) {
	f := newFixture(t, h)
	done, cancelled := f.createRun("j"), f.createRun("j-cancelled")
	f.done(f.claimOne("j", done))
	f.cancel("a queued run", cancelled, true, nil)
	for _, id := range []workflow.RunID{done, cancelled} {
		_, err := f.be.Deliver(f.ctx, id, journal.Record{ID: "late", Output: []byte(`1`)})
		f.wantErr("deliver to a run that is "+string(f.get(id).Status), err, journal.ErrRunEnded)
		if n := len(f.signals(id, "late")); n != 0 {
			t.Fatalf("a run that ended kept %d signals", n)
		}
	}
}

// viewWhole: a View holds the run's current records with their inputs, the
// ended attempts and generations with theirs, and the children its calls
// started; an unknown run is ErrNotFound.
func viewWhole(t *testing.T, h Harness) {
	f := newFixture(t, h)
	vw := f.viewer()
	id := f.createRun("parent")
	c := f.claimOne("parent", id)
	old := rec("old#0", journal.StatusDone)
	old.Input = []byte(`{"n":1}`)
	f.noErr("put", f.be.Put(f.ctx, id, c.Lease, old))
	inst := journal.NewInstanceID()
	f.settle(c, nextGeneration(inst))
	c = f.claimOne("parent", id)
	cur := rec("cur#0", journal.StatusDone)
	cur.Input = []byte(`{"n":2}`)
	f.noErr("put", f.be.Put(f.ctx, id, c.Lease, cur))
	child := f.callTo(c, "pay#0", "child", "kid", nil).ID
	v, err := vw.View(f.ctx, id)
	f.noErr("view", err)
	f.check("the view", v, fact{"run", v.Run == id && v.Flow == "parent"}, fact{"generation", v.Generation == 2 && v.Instance == inst},
		fact{"records", len(v.Records) == 2 && v.Records[0].Key == "cur#0"}, fact{"inputs", string(v.Inputs["cur#0"]) == `{"n":2}`},
		fact{"children", len(v.Children) == 1 && v.Children[0].Run == child && v.Children[0].Record == "pay#0"},
		fact{"history", len(v.Past) == 1 && v.Past[0].Generation == 1 && v.Past[0].Continued && len(v.Past[0].Records) == 1 &&
			v.Past[0].Records[0].Key == "old#0" && string(v.Past[0].Records[0].Input) == `{"n":1}`})
	f.park(c, "pay#0", "kid")
	f.reset(id, journal.ResetRequest{From: journal.FromStart})
	v, err = vw.View(f.ctx, id)
	f.noErr("view", err)
	inputs := map[string]string{} // of the ended stretches, by record
	for _, p := range v.Past {
		for _, r := range p.Records {
			inputs[r.Key] = string(r.Input)
		}
	}
	f.check("the view after a reset", v, fact{"attempt", v.Attempt == 2}, fact{"records", len(v.Records) == 0},
		fact{"history", len(v.Past) == 2 && inputs["old#0"] == `{"n":1}` && inputs["cur#0"] == `{"n":2}`})
	_, err = vw.View(f.ctx, "r_missing")
	f.wantErr("view of an unknown run", err, journal.ErrNotFound)
}

// viewLongHistory: the write that makes the history of a run long, here by the
// size of its results, adds one line about it to the run's page. A shorter
// history has no such line, and the next write adds no second one.
func viewLongHistory(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.need(backend.CapView)
	id := f.createRun("lh")
	c := f.claimOne("lh", id)
	for i, want := range []int{0, 0, 0, 1, 1} { // it is long at 4 MB
		r := rec(fmt.Sprintf("big%d#0", i), journal.StatusDone)
		r.Output = []byte(`"` + strings.Repeat("x", 1<<20) + `"`)
		f.noErr("put", f.be.Put(f.ctx, id, c.Lease, r))
		v, err := f.viewer().View(f.ctx, id)
		f.noErr("view", err)
		lines := 0
		for _, l := range v.Page {
			if strings.Contains(string(l.Output), "the history is getting long") {
				lines++
			}
		}
		if lines != want {
			t.Fatalf("%d lines about the history after %d MB, want %d: %+v", lines, i+1, want, v.Page)
		}
	}
}
