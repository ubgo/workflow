package backendtest

import (
	"testing"

	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

func init() {
	register("continue/starts-the-next-generation", continueNext)
	register("continue/late-child-end-is-history", continueLateEnd)
	register("continue/moves-only-to-a-body-that-opted-in", continuePin)
}

// next is the settlement that continues a run as new.
func next(instance string) journal.Settlement {
	return journal.Settlement{Status: journal.RunQueued, Continue: &journal.Continue{Input: []byte(`{"page":2}`), Codec: journal.JSONCodec,
		Writer: "v1 main.Page", Instance: instance}}
}

// continueNext: a Continue settle ends the generation and starts the next one
// in one write: due now, with its own input and no records but the signals no
// wait took. The run's identity, its start input, stays.
func continueNext(t *testing.T, h Harness) {
	f := newFixture(t, h)
	id := f.create(newRun("cn", "feed-1"))[0]
	for _, s := range []string{"took", "left"} {
		f.no("deliver", only(f.be.Deliver(f.ctx, id, journal.Record{ID: s, Output: []byte(`1`)})))
	}
	c := f.claimOne("cn", id)
	took := rec("took#0", journal.StatusDone)
	took.Kind, took.ID, took.Took = journal.KindWait, "took", f.signals(id, "took")[0].Key
	f.no("put", f.be.Put(f.ctx, id, c.Lease, rec("a#0", journal.StatusDone), took))
	inst := journal.NewInstanceID()
	f.settle(c, next(inst))
	r := f.get(id)
	f.all("the next generation", r, check{"status", r.Status == journal.RunQueued}, check{"generation", r.Generation == 2}, check{"attempt", r.Attempt == 1},
		check{"instance", r.Instance == inst && r.FirstInstance == c.Row.Instance}, check{"pin", r.Pin == 1}, check{"start input", r.InputFP == c.Row.InputFP})
	if recs := f.records(id); len(recs) != 1 || recs[0].ID != "left" {
		t.Fatalf("the next generation reads %+v, want the signal no wait took", recs)
	}
	if cr, err := f.createOne(newRun("cn", "feed-1")); err != nil || cr.ID != id || !cr.Existing {
		t.Fatalf("a start of the continued run's key with its start input: %+v, %v; want the run", cr, err)
	}
	b := f.claimOne("cn", id).Begun
	if string(b.Input) != `{"page":2}` || b.Writer != "v1 main.Page" || b.Generation != 2 || b.Count != 1 {
		t.Fatalf("the next generation's pass is told %+v, want its own input and one kept signal", b)
	}
}

// continueLateEnd: a child that outlives the generation that called it ends
// into that generation's history: the next one neither wakes nor reads it.
func continueLateEnd(t *testing.T, h Harness) {
	f := newFixture(t, h)
	p := f.one("parent")
	c := f.claimOne("parent", p)
	child := f.callTo(c, "pay#0", "child", "kid", func(nr *backend.NewRun) { nr.Parent.Detached = true }).ID
	f.settle(c, next(journal.NewInstanceID()))
	c = f.claimOne("parent", p)
	f.settle(c, journal.Settlement{Status: journal.RunWaiting, Waits: []journal.Waiting{{Kind: journal.KindWait, Key: "ok#0", Signal: "ok"}}})
	f.done(f.claimOne("child", child))
	f.status(p, journal.RunWaiting)
	if recs := f.records(p); len(recs) != 0 {
		t.Fatalf("the next generation reads the end of the last one's child: %+v", recs)
	}
}

// continuePin: the next generation keeps the run's pin, and moves to the
// current version only when that is newer and every live node that serves it
// declares ContinueFrom covering the pin (design 4.9 point 8).
func continuePin(t *testing.T, h Harness) {
	v2 := func(from int) backend.ServedVersion { return backend.ServedVersion{Version: 2, ContinueFrom: from} }
	for _, tc := range []struct {
		name string
		a, b backend.ServedVersion // what two live nodes serve beside version 1
		want int
	}{
		{"no node opted in", v2(0), v2(0), 1},
		{"one of two opted in", v2(1), v2(0), 1},
		{"every node opted in", v2(1), v2(1), 2},
		{"opted in from a later version", v2(2), v2(2), 1},
	} {
		f := newFixture(t, h)
		id := f.one("cp")
		f.claimAs("n2", "cp", 0, backend.ServedVersion{Version: 1}, tc.b)
		cs := f.claimAs("n1", "cp", 1, backend.ServedVersion{Version: 1}, tc.a)
		if len(cs) != 1 {
			t.Fatalf("claim took %d runs, want 1", len(cs))
		}
		f.settle(cs[0], next(journal.NewInstanceID()))
		if r := f.get(id); r.Pin != tc.want || r.Version != tc.want {
			t.Fatalf("%s: the next generation is pinned to %d, want %d", tc.name, r.Pin, tc.want)
		}
	}
}
