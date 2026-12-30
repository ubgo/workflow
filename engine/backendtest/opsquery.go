package backendtest

import (
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

func init() {
	register("query/ended-before", queryEndedBefore)
	register("pause/default-queue", pauseDefaultQueue)
}

// queryEndedBefore: EndedBefore keeps only runs whose end time is set and
// before it; a live run never matches.
func queryEndedBefore(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.need(backend.CapQuery)
	qr := f.be.(backend.Querier)
	done := func() workflow.RunID {
		id := f.one("eb")
		f.settle(f.claimOne("eb", id), journal.Settlement{Status: journal.RunDone, Output: []byte(`1`)})
		return id
	}
	early := done()
	f.wait(time.Second)
	cut, err := f.be.Now(f.ctx)
	if err != nil {
		t.Fatal(err)
	}
	f.wait(time.Second)
	done()
	f.one("eb")
	p, err := qr.Query(f.ctx, backend.RunQuery{Flow: "eb", EndedBefore: cut})
	if err != nil || len(p.Runs) != 1 || p.Runs[0].ID != early {
		t.Fatalf("EndedBefore matched %d runs (%v), want %s alone", len(p.Runs), err, early)
	}
}

// pauseDefaultQueue: a pause with neither a queue nor a flow is the default
// queue's; a named queue goes on.
func pauseDefaultQueue(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.need(backend.CapPause)
	f.need(backend.CapQueue)
	p := f.be.(backend.Pauser)
	def, named := f.queued("pd", ""), f.queued("pd", "named")
	if err := p.SetPaused(f.ctx, backend.PauseTarget{}, true); err != nil {
		t.Fatal(err)
	}
	cs := f.claim("n1", 10, "pd")
	if len(cs) != 1 || cs[0].Row.ID != named {
		t.Fatalf("with the default queue paused the claim took %v, want %s alone", ids(cs), named)
	}
	if err := p.SetPaused(f.ctx, backend.PauseTarget{}, false); err != nil {
		t.Fatal(err)
	}
	f.claimOne("pd", def)
}
