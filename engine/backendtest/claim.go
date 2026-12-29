package backendtest

import (
	"fmt"
	"sync"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

func init() {
	register("claim/stale-lease-writes-nothing", claimStaleLease)
	register("claim/two-claimers-race", claimRace)
	register("claim/stalled-lease", claimStalled)
}

// claimStaleLease: after a pass settles, its lease writes nothing: Put and
// Settle with it are ErrLeaseLost and the run stays as settled.
func claimStaleLease(t *testing.T, h Harness) {
	f := newFixture(t, h)
	id := f.one("c")
	c := f.claimOne("c", id)
	f.settle(c, journal.Settlement{Status: journal.RunDone, Output: []byte(`1`)})
	f.lost("Put", f.be.Put(f.ctx, id, c.Lease, rec("late#0", journal.StatusDone)))
	f.lost("Settle", only(f.be.Settle(f.ctx, c.Lease, journal.Settlement{Run: id, Status: journal.RunFailed})))
	f.status(id, journal.RunDone)
	if s, err := f.be.Snapshot(f.ctx, id); err != nil || len(s.Records) != 0 {
		t.Fatalf("snapshot after stale writes: %d records, %v", len(s.Records), err)
	}
}

// claimRace: many claimers at once take each due run once.
func claimRace(t *testing.T, h Harness) {
	f := newFixture(t, h)
	const runs, claimers = 40, 8
	for range runs {
		f.one("race")
	}
	var mu sync.Mutex
	seen := map[workflow.RunID]string{}
	var wg sync.WaitGroup
	for i := range claimers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			node := fmt.Sprintf("n%d", i)
			for {
				cs, _, err := f.be.Claim(f.ctx, f.request(node, 3, "race"))
				if err != nil {
					t.Error(err)
					return
				}
				if len(cs) == 0 {
					return
				}
				mu.Lock()
				for _, c := range cs {
					if by, ok := seen[c.Row.ID]; ok {
						t.Errorf("run %s claimed by %s and %s", c.Row.ID, by, node)
					}
					seen[c.Row.ID] = node
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if len(seen) != runs {
		t.Fatalf("%d of %d runs claimed", len(seen), runs)
	}
}

// claimStalled: a pass whose lease ended on the backend's clock loses the
// run to the next claim; its Put and Settle are refused, and the record it
// left running counts a reclaim.
func claimStalled(t *testing.T, h Harness) {
	f := newExpiring(t, h)
	id := f.one("s")
	a := f.claimOne("s", id)
	if err := f.be.Put(f.ctx, id, a.Lease, rec("charge#0", journal.StatusRunning)); err != nil {
		t.Fatal(err)
	}
	if cs := f.claim("n2", 10, "s"); len(cs) != 0 {
		t.Fatalf("a live lease was claimed again")
	}
	f.wait(f.lease + f.lease/4)
	b := f.claimOne("s", id)
	f.lost("Put", f.be.Put(f.ctx, id, a.Lease, rec("charge#0", journal.StatusDone)))
	f.lost("Settle", only(f.be.Settle(f.ctx, a.Lease, journal.Settlement{Run: id, Status: journal.RunDone})))
	s, err := f.be.Snapshot(f.ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if len(s.Records) != 1 || s.Records[0].Status != journal.StatusRunning || s.Records[0].Reclaims != 1 {
		t.Fatalf("after the reclaim: %+v, want charge#0 running with 1 reclaim", s.Records)
	}
	f.settle(b, journal.Settlement{Status: journal.RunDone, Output: []byte(`1`)})
	f.status(id, journal.RunDone)
}
