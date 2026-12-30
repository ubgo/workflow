package backendtest

import (
	"errors"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

func init() {
	register("versions/counts-live-runs", versionsCount)
	register("get/by-flow-and-key", getByKey)
	register("limits/continue-keeps-slots", limitsContinue)
}

// versionsCount: Versions counts live runs per flow and pin: a done run is
// not counted, a failed one is (it can be resumed), and a due run gives the
// oldest due time.
func versionsCount(t *testing.T, h Harness) {
	f := newFixture(t, h)
	done, failed := f.one("vc"), f.one("vc")
	v2 := newRun("vc", "")
	v2.Version = 2
	f.create(v2)
	cs := f.claim("n1", 10, "vc") // the version 2 run has no body here
	if len(cs) != 2 {
		t.Fatalf("claim took %v, want the two version 1 runs", ids(cs))
	}
	for _, c := range cs {
		if c.Row.ID == done {
			f.settle(c, journal.Settlement{Status: journal.RunDone, Output: []byte(`1`)})
		} else if c.Row.ID == failed {
			f.settle(c, journal.Settlement{Status: journal.RunFailed})
		}
	}
	if c := f.version("vc", 1); c.Runs != 1 {
		t.Fatalf("version 1: %+v, want 1 live run (the failed one)", c)
	}
	c := f.version("vc", 2)
	if c.Runs != 1 || c.OldestDue.IsZero() || c.Served {
		t.Fatalf("version 2: %+v, want 1 due run, not served", c)
	}
}

// getByKey: Get finds a keyed run by its flow and key, and the same key on
// another flow names nothing.
func getByKey(t *testing.T, h Harness) {
	f := newFixture(t, h)
	id := f.create(newRun("gk", "order-7"))[0]
	r, err := f.be.Get(f.ctx, workflow.RunRef{Flow: "gk", Key: "order-7"})
	if err != nil || r.ID != id || r.Key != "order-7" || r.Flow != "gk" {
		t.Fatalf("get by flow and key: %+v, %v; want run %s", r, err, id)
	}
	if _, err := f.be.Get(f.ctx, workflow.RunRef{Flow: "other", Key: "order-7"}); !errors.Is(err, journal.ErrNotFound) {
		t.Fatalf("get of the key on another flow: %v, want ErrNotFound", err)
	}
}

// limitsContinue: a run that continues as new keeps its limit slots into
// the next generation: another run of the key is refused meanwhile, and the
// next generation is admitted.
func limitsContinue(t *testing.T, h Harness) {
	f := newFixture(t, h)
	lim := f.limiter()
	key := journal.LimitKey{Key: "feed:1", Max: 1}
	nr := newRun("ct", "")
	nr.Limits = []journal.LimitKey{key}
	a := f.create(nr)[0]
	ca := f.claimOne("ct", a)
	if !f.admit(ca, nil, key) {
		t.Fatal("the first run of an empty key was refused")
	}
	f.settle(ca, journal.Settlement{Status: journal.RunQueued, Continue: &journal.Continue{Input: []byte(`{}`), Codec: journal.JSONCodec,
		Instance: journal.NewInstanceID(), Target: 1}})
	if n, _, err := lim.Holding(f.ctx, key.Key); err != nil || n != 1 {
		t.Fatalf("after the continue: Holding %d, %v; want 1", n, err)
	}
	nb := newRun("ct", "")
	nb.Limits = []journal.LimitKey{key}
	b := f.create(nb)[0]
	cs := f.claim("n1", 10, "ct")
	byID := map[workflow.RunID]backend.Claimed{}
	for _, c := range cs {
		byID[c.Row.ID] = c
	}
	cb, okB := byID[b]
	ca2, okA := byID[a]
	if !okA || !okB {
		t.Fatalf("claim took %v, want both runs", ids(cs))
	}
	if f.admit(cb, nil, key) { // first, so a slot given back at the continue is free for it
		t.Fatal("another run of the key was admitted while the continued run held its slot")
	}
	if !f.admit(ca2, nil, key) {
		t.Fatal("the next generation was refused its own slot")
	}
}
