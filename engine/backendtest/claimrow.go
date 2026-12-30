package backendtest

import (
	"slices"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

func init() {
	register("claim/row-holds-the-lease", claimRow)
	register("claim/begun-says-where-the-run-is", claimBegun)
	register("claim/job-reclaims", claimReclaimsJob)
	register("claim/body-that-upgrades", claimUpgrade)
	register("claim/oldest-due-first", claimOrder)
}

// claimRow: a claimed run is running, and its row names the node and the
// lease's end by the backend's clock; both are gone when the pass is over.
func claimRow(t *testing.T, h Harness) {
	f := newFixture(t, h)
	id := f.one("cw")
	before := f.now()
	c := f.claimOne("cw", id)
	after := f.now()
	for _, r := range []backend.RunRow{c.Row, f.get(id)} {
		f.all("a claimed run's row", r, check{"status", r.Status == journal.RunRunning}, check{"node", r.Node == "n1"},
			check{"lease end", !r.LeaseEnd.Before(before.Add(f.lease)) && !r.LeaseEnd.After(after.Add(f.lease))})
	}
	if c.Body != 1 || c.Lease.Token == "" {
		t.Fatalf("the claim gave body %d under lease %q, want body 1 and a token", c.Body, c.Lease.Token)
	}
	f.done(c)
	if r := f.get(id); r.Node != "" || !r.LeaseEnd.IsZero() {
		t.Fatalf("a done run's row still names node %q and lease end %v", r.Node, r.LeaseEnd)
	}
}

// claimBegun: Claimed.Begun tells the pass its run's identity, its input and
// what it saved: a Count of 0 is why a pass never reads the journal, so a
// wrong one loses the history.
func claimBegun(t *testing.T, h Harness) {
	f := newFixture(t, h)
	nr := newRun("bg", "order-1")
	nr.Writer = "v1 main.Order"
	if backend.Has(f.be, backend.CapLabels) {
		nr.Labels = map[string]string{"tenant": "acme"}
	}
	id := f.create(nr)[0]
	c := f.claimOne("bg", id)
	b := c.Begun
	f.all("the first pass", b, check{"count", b.Count == 0}, check{"instance", b.Instance == nr.Instance && b.FirstInstance == nr.Instance},
		check{"generation", b.Generation == 1 && b.Attempt == 1}, check{"pin", b.Pin == 1 && b.Version == 1}, check{"key hash", b.KeyHash == nr.KeyHash},
		check{"input", string(b.Input) == string(nr.Input) && b.Codec == nr.Codec && b.Writer == nr.Writer}, check{"key", b.Key == nr.Key},
		check{"labels", b.Labels["tenant"] == nr.Labels["tenant"]}, check{"timeout start", !b.TimeoutFrom.IsZero()}, check{"tries", b.BodyTries == 0})
	f.settle(c, journal.Settlement{Status: journal.RunQueued, DueAt: f.now(), BodyTries: 1, BodyErr: &journal.SavedError{Msg: "no"}})
	c = f.claimOne("bg", id)
	if c.Begun.BodyTries != 1 {
		t.Fatalf("a job's second try is told %d tries ended, want 1", c.Begun.BodyTries)
	}
	f.no("put", f.be.Put(f.ctx, id, c.Lease, rec("a#0", journal.StatusDone)))
	f.no("deliver", only(f.be.Deliver(f.ctx, id, journal.Record{ID: "go", Output: []byte(`1`)})))
	f.settle(c, journal.Settlement{Status: journal.RunWaiting})
	if c = f.claimOne("bg", id); c.Begun.Count != 2 || c.Row.Records != 2 {
		t.Fatalf("after one record and one signal the pass is told %d, the row %d; want 2", c.Begun.Count, c.Row.Records)
	}
}

// claimReclaimsJob: a plain job whose worker died counts a reclaim of its
// body; one given back counts none, since nobody died.
func claimReclaimsJob(t *testing.T, h Harness) {
	f := newExpiring(t, h)
	id := f.one("rj")
	c := f.claimOne("rj", id)
	f.settle(c, journal.Settlement{Abandon: true})
	if c = f.claimOne("rj", id); c.Begun.BodyReclaims != 0 {
		t.Fatalf("a job given back counts %d reclaims, want 0", c.Begun.BodyReclaims)
	}
	f.wait(f.lease + f.lease/4)
	if c = f.claimOne("rj", id); c.Begun.BodyReclaims != 1 {
		t.Fatalf("a job whose lease ended counts %d reclaims, want 1", c.Begun.BodyReclaims)
	}
	// How the last try ended goes with the claim: it is all a late job says of
	// itself (design 4.6, Until).
	last := func(when string, cut bool, msg string) {
		t.Helper()
		got := ""
		if c.Begun.BodyErr != nil {
			got = c.Begun.BodyErr.Msg
		}
		if c.Begun.BodyCut != cut || got != msg {
			t.Fatalf("%s: cut off %v, last error %q; want %v, %q", when, c.Begun.BodyCut, got, cut, msg)
		}
	}
	last("its worker died", true, "")
	f.settle(c, journal.Settlement{Status: journal.RunQueued, DueAt: f.now(), BodyTries: 1, BodyErr: &journal.SavedError{Msg: "no"}})
	c = f.claimOne("rj", id)
	last("a try ended", false, "no")
	f.settle(c, journal.Settlement{Abandon: true, Unbegun: true})
	c = f.claimOne("rj", id)
	last("given back before its body began", false, "no")
	f.settle(c, journal.Settlement{Abandon: true, BodyKeyed: true})
	c = f.claimOne("rj", id)
	last("given back in its body, which read its key", true, "no")
	f.settle(c, journal.Settlement{Status: journal.RunQueued, DueAt: f.now(), BodyTries: 2, BodyErr: &journal.SavedError{Msg: "nor now"}})
	f.settle(f.claimOne("rj", id), journal.Settlement{Abandon: true, BodyUnsure: true})
	c = f.claimOne("rj", id)
	last("given back in its body, which did not", true, "nor now")
}

// claimUpgrade: a run goes to a worker that has a body of its version, or one
// that upgrades from it; the claim names the body and never moves the pin.
func claimUpgrade(t *testing.T, h Harness) {
	f := newFixture(t, h)
	id := f.one("up")
	if cs := f.claimAs("n1", "up", 10, backend.ServedVersion{Version: 2}); len(cs) != 0 {
		t.Fatal("a worker with version 2 alone took a run pinned to 1")
	}
	upgrades := backend.ServedVersion{Version: 3, UpgradeFrom: 1}
	cs := f.claimAs("n1", "up", 10, backend.ServedVersion{Version: 2}, upgrades)
	if len(cs) != 1 || cs[0].Row.ID != id || cs[0].Body != 3 || cs[0].Row.Pin != 1 {
		t.Fatalf("a worker whose version 3 upgrades from 1 took %+v, want run %s with body 3, pinned to 1", cs, id)
	}
	f.settle(cs[0], journal.Settlement{Abandon: true})
	if !f.version("up", 1).Served {
		t.Fatal("version 1 is not served, though a live node has a body that upgrades from it")
	}
	cs = f.claimAs("n1", "up", 10, backend.ServedVersion{Version: 1}, upgrades)
	if len(cs) != 1 || cs[0].Body != 1 {
		t.Fatalf("a worker with bodies 1 and 3 took %+v, want body 1", cs)
	}
}

// claimOrder: among runs of one priority the one due first is taken first.
func claimOrder(t *testing.T, h Harness) {
	f := newFixture(t, h)
	var want, got []workflow.RunID
	for range 6 {
		want = append(want, f.one("or"))
		f.wait(5 * time.Millisecond)
	}
	for range want {
		cs := f.claim("n1", 1, "or")
		if len(cs) != 1 {
			t.Fatalf("claim of one took %d runs", len(cs))
		}
		got = append(got, cs[0].Row.ID)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("claim order %v, want the runs as they came due %v", got, want)
	}
}
