package backendtest

import (
	"testing"

	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

var continueCases = []testCase{
	{"continue/starts-the-next-generation", continueNext},
	{"continue/late-child-end-is-history", continueLateEnd},
	{"continue/moves-only-to-a-body-that-opted-in", continuePin},
}

// continueNext: a Continue settle ends the generation and starts the next one
// in one write: due now, with its own input and no records but the signals no
// wait took. The run's identity, its start input, stays.
func continueNext(t *testing.T, h Harness) {
	f := newFixture(t, h)
	id := f.create(newRun("cn", "feed-1"))[0]
	for _, s := range []string{"took", "left"} {
		f.noErr("deliver", errOf(f.be.Deliver(f.ctx, id, journal.Record{ID: s, Output: []byte(`1`)})))
	}
	c := f.claimOne("cn", id)
	took := rec("took#0", journal.StatusDone)
	took.Kind, took.ID, took.Took = journal.KindWait, "took", f.signals(id, "took")[0].Key
	f.noErr("put", f.be.Put(f.ctx, id, c.Lease, rec("a#0", journal.StatusDone), took))
	inst := journal.NewInstanceID()
	f.settle(c, nextGeneration(inst))
	r := f.get(id)
	f.check("the next generation", r, fact{"status", r.Status == journal.RunQueued}, fact{"generation", r.Generation == 2}, fact{"attempt", r.Attempt == 1},
		fact{"instance", r.Instance == inst && r.FirstInstance == c.Row.Instance}, fact{"pin", r.Pin == 1}, fact{"start input", r.InputFP == c.Row.InputFP})
	if recs := f.records(id); len(recs) != 1 || recs[0].ID != "left" {
		t.Fatalf("the next generation reads %+v, want the signal no wait took", recs)
	}
	if cr, err := f.tryCreate(newRun("cn", "feed-1")); err != nil || cr.ID != id || !cr.Existing {
		t.Fatalf("a start of the continued run's key with its start input: %+v, %v; want the run", cr, err)
	}
	b := f.claimOne("cn", id).Begun
	if string(b.Input) != `{"page":2}` || b.Writer != "v1 main.Page" || b.Generation != 2 || b.Count != 1 {
		t.Fatalf("the next generation's pass is told %+v, want its own input and one kept signal", b)
	}
}

// continueLateEnd: a child that outlives the generation that called it ends into
// the history of that generation, where a person finds it. The next one is not woken
// by it and does not read it.
func continueLateEnd(t *testing.T, h Harness) {
	f := newFixture(t, h)
	p := f.createRun("parent")
	c := f.claimOne("parent", p)
	child := f.callTo(c, "pay#0", "child", "kid", func(nr *backend.NewRun) { nr.Parent.Detached = true }).ID
	f.settle(c, nextGeneration(journal.NewInstanceID()))
	old := c
	c = f.claimOne("parent", p)
	f.settle(c, journal.Settlement{Status: journal.RunWaiting, Waits: []journal.Waiting{{Kind: journal.KindWait, Key: "ok#0", Signal: "ok"}}})
	f.done(f.claimOne("child", child))
	f.wantStatus(p, journal.RunWaiting)
	if recs := f.records(p); len(recs) != 0 {
		t.Fatalf("the next generation reads the end of the last one's child: %+v", recs)
	}
	f.wantOldEnd(old, "pay#0")
}

// continuePin: the next generation keeps the version of the run. It moves to the
// current version only when that is newer and every live node that serves it
// says, with ContinueFrom, that it takes over runs of the old one.
func continuePin(t *testing.T, h Harness) {
	type bodies []backend.ServedVersion
	v := func(version, from int) backend.ServedVersion {
		return backend.ServedVersion{Version: version, ContinueFrom: from}
	}
	for _, tc := range []struct {
		name       string
		pin        int    // of the run
		a, b, dead bodies // what two live nodes serve, and one that is not live any more
		want       int
	}{
		{"no node opted in", 1, bodies{v(1, 0), v(2, 0)}, bodies{v(1, 0), v(2, 0)}, nil, 1},
		{"one of two opted in", 1, bodies{v(1, 0), v(2, 1)}, bodies{v(1, 0), v(2, 0)}, nil, 1},
		{"every node opted in", 1, bodies{v(1, 0), v(2, 1)}, bodies{v(1, 0), v(2, 1)}, nil, 2},
		{"opted in from a later version", 1, bodies{v(1, 0), v(2, 2)}, bodies{v(1, 0), v(2, 2)}, nil, 1},
		{"every live node opted in, a dead one did not", 1, bodies{v(1, 0), v(2, 1)}, bodies{v(1, 0), v(2, 1)}, bodies{v(1, 0), v(2, 0)}, 2},
		{"the current version is older", 2, bodies{v(1, 1), v(2, 0)}, bodies{v(1, 1)}, nil, 2},
	} {
		f := newFixture(t, h)
		nr := newRun("cp", "")
		nr.Version = tc.pin
		id := f.create(nr)[0]
		if tc.dead != nil {
			f.claimAs("n3", "cp", 0, tc.dead...)
			f.wait(2 * f.request("n3", 0).LiveWithin)
		}
		f.claimAs("n2", "cp", 0, tc.b...)
		cs := f.claimAs("n1", "cp", 1, tc.a...)
		if len(cs) != 1 {
			t.Fatalf("claim took %d runs, want 1", len(cs))
		}
		f.settle(cs[0], nextGeneration(journal.NewInstanceID()))
		if r := f.get(id); r.Pin != tc.want || r.Version != tc.want {
			t.Fatalf("%s: the next generation is pinned to %d, want %d", tc.name, r.Pin, tc.want)
		}
	}
}
