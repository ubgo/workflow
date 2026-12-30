package backendtest

import (
	"testing"
	"time"

	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

func init() {
	register("settle/commit-time", settleCommitTime)
}

// settleCommitTime: a settle that commits late carries its commit time, not
// the engine reading in Settlement.Now (6.2), so a prune by EndedBefore never
// takes a run whose end committed after the cut-off.
func settleCommitTime(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.need(backend.CapQuery)
	delay := 2 * time.Minute // past the prune margin, inside the lease
	f.lease = 10 * time.Minute
	if f.real {
		delay, f.lease = 300*time.Millisecond, 5*time.Second
	}
	id := f.one("ct")
	c := f.claimOne("ct", id)
	t0, err := f.be.Now(f.ctx)
	if err != nil {
		t.Fatal(err)
	}
	f.wait(delay) // the write is slow: the backend clock moves on before it commits
	f.settle(c, journal.Settlement{Status: journal.RunDone, Output: []byte(`1`), Now: t0})
	if ended := f.get(id).Ended; ended.Before(t0.Add(delay)) {
		t.Fatalf("the run ended at %v, the engine reading; want the commit time, at or after %v", ended, t0.Add(delay))
	}
	cut := t0.Add(delay / 2)
	p, err := f.be.(backend.Querier).Query(f.ctx, backend.RunQuery{Flow: "ct", EndedBefore: cut})
	if err != nil || len(p.Runs) != 0 {
		t.Fatalf("EndedBefore %v matched %d runs (%v), want none: the end committed after it", cut, len(p.Runs), err)
	}
}
