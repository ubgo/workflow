package backendtest

import (
	"slices"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

func init() {
	register("claim/holds-key-hash-and-needs-key", claimHolds)
	register("claim/queue-filter", claimQueue)
	register("claim/paused-queue-and-flow", claimPaused)
	register("claim/priority-order", claimPriority)
	register("claim/max-0-records-the-node", claimMaxZero)
}

// claimWith claims up to 10 runs of flow with the request changed by edit.
func (f *fixture) claimWith(flow string, edit func(*backend.ClaimRequest)) []backend.Claimed {
	f.t.Helper()
	req := f.request("n1", 10, flow)
	edit(&req)
	cs, _, err := f.be.Claim(f.ctx, req)
	if err != nil {
		f.t.Fatalf("claim: %v", err)
	}
	return cs
}

// ids are the claimed run ids.
func ids(cs []backend.Claimed) []workflow.RunID {
	out := make([]workflow.RunID, len(cs))
	for i, c := range cs {
		out[i] = c.Row.ID
	}
	return out
}

// claimHolds: a run whose keys use a keyed hash is taken only by a worker
// holding "hash:<id>", and a run given back with NeedsKey only by one
// holding every named value.
func claimHolds(t *testing.T, h Harness) {
	f := newFixture(t, h)
	nr := newRun("hk", "")
	nr.KeyHash = "hmac-sha256/k1"
	id := f.create(nr)[0]
	if cs := f.claim("n1", 10, "hk"); len(cs) != 0 {
		t.Fatal("a worker without hash:k1 took a run keyed under hmac-sha256/k1")
	}
	cs := f.claimWith("hk", func(r *backend.ClaimRequest) { r.Holds = append(r.Holds, "hash:k1") })
	if len(cs) != 1 || cs[0].Row.ID != id {
		t.Fatalf("a worker holding hash:k1 took %v, want %s", ids(cs), id)
	}
	if _, err := f.be.Settle(f.ctx, cs[0].Lease, journal.Settlement{Run: id, Abandon: true, NeedsKey: []string{"seal:s1"}}); err != nil {
		t.Fatal(err)
	}
	if got := f.get(id).NeedsKey; !slices.Contains(got, "seal:s1") {
		t.Fatalf("the row's NeedsKey is %v, want it to name seal:s1", got)
	}
	if cs := f.claimWith("hk", func(r *backend.ClaimRequest) { r.Holds = append(r.Holds, "hash:k1") }); len(cs) != 0 {
		t.Fatal("a worker without seal:s1 took a run given back for it")
	}
	cs = f.claimWith("hk", func(r *backend.ClaimRequest) { r.Holds = append(r.Holds, "hash:k1", "seal:s1") })
	if len(cs) != 1 || cs[0].Row.ID != id {
		t.Fatalf("a worker holding seal:s1 took %v, want %s", ids(cs), id)
	}
}

// queued creates a run of flow in queue q.
func (f *fixture) queued(flow, q string) workflow.RunID {
	f.t.Helper()
	nr := newRun(flow, "")
	nr.Queue = q
	return f.create(nr)[0]
}

// claimQueue: a claim that names queues takes runs of those queues only.
func claimQueue(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.need(backend.CapQueue)
	a, _ := f.queued("qf", "a"), f.queued("qf", "b")
	cs := f.claimWith("qf", func(r *backend.ClaimRequest) { r.Queues = []string{"a"} })
	if len(cs) != 1 || cs[0].Row.ID != a {
		t.Fatalf("a claim of queue a took %v, want %s alone", ids(cs), a)
	}
	if cs[0].Row.Queue != "a" {
		t.Fatalf("the claimed row's queue is %q, want a", cs[0].Row.Queue)
	}
}

// claimPaused: a paused flow or queue is passed over at claim, Paused lists
// what is paused, and unpausing makes the runs claimable again.
func claimPaused(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.need(backend.CapPause)
	f.need(backend.CapQueue)
	p := f.be.(backend.Pauser)
	set := func(tg backend.PauseTarget, on bool) {
		t.Helper()
		if err := p.SetPaused(f.ctx, tg, on); err != nil {
			t.Fatal(err)
		}
	}
	slow, fast := f.queued("pz", "slow"), f.queued("pz", "fast")
	set(backend.PauseTarget{Flow: "pz"}, true)
	if cs := f.claim("n1", 10, "pz"); len(cs) != 0 {
		t.Fatalf("a paused flow's runs were claimed: %v", ids(cs))
	}
	set(backend.PauseTarget{Queue: "slow"}, true)
	got, err := p.Paused(f.ctx)
	if err != nil || len(got) != 2 || !slices.Contains(got, backend.PauseTarget{Flow: "pz"}) || !slices.Contains(got, backend.PauseTarget{Queue: "slow"}) {
		t.Fatalf("Paused: %v, %v; want the flow pz and the queue slow", got, err)
	}
	set(backend.PauseTarget{Flow: "pz"}, false)
	cs := f.claim("n1", 10, "pz")
	if len(cs) != 1 || cs[0].Row.ID != fast {
		t.Fatalf("with the queue slow paused the claim took %v, want %s alone", ids(cs), fast)
	}
	set(backend.PauseTarget{Queue: "slow"}, false)
	if got, _ := p.Paused(f.ctx); len(got) != 0 {
		t.Fatalf("Paused after both were resumed: %v", got)
	}
	f.claimOne("pz", slow)
}

// claimPriority: a claim takes the higher priority first, whatever the
// creation order.
func claimPriority(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.need(backend.CapPriority)
	mk := func(p int) workflow.RunID {
		nr := newRun("pr", "")
		nr.Priority = p
		return f.create(nr)[0]
	}
	var want []workflow.RunID
	for p := range 6 { // created lowest first; a claim that ignores priority matches by chance once in 720
		want = slices.Insert(want, 0, mk(p+1))
	}
	var order []workflow.RunID
	for range want {
		cs := f.claim("n1", 1, "pr")
		if len(cs) != 1 {
			t.Fatalf("claim of one took %d runs", len(cs))
		}
		order = append(order, cs[0].Row.ID)
	}
	if !slices.Equal(order, want) {
		t.Fatalf("claim order %v, want %v (priority 6 down to 1)", order, want)
	}
}

// claimMaxZero: Max 0 takes no run and records the node, so the version it
// serves counts as served.
func claimMaxZero(t *testing.T, h Harness) {
	f := newFixture(t, h)
	id := f.one("mz")
	if v := f.version("mz", 1); v.Served {
		t.Fatal("version 1 is served before any node claimed")
	}
	if cs := f.claim("n1", 0, "mz"); len(cs) != 0 {
		t.Fatalf("Max 0 took %d runs", len(cs))
	}
	f.status(id, journal.RunQueued)
	if v := f.version("mz", 1); !v.Served || v.Runs != 1 {
		t.Fatalf("after a Max 0 claim the count is %+v, want 1 run, served", v)
	}
}

// version is the Versions count of one flow and pin; zero when not listed.
func (f *fixture) version(flow string, pin int) backend.VersionCount {
	f.t.Helper()
	vs, err := f.be.Versions(f.ctx)
	if err != nil {
		f.t.Fatalf("versions: %v", err)
	}
	for _, v := range vs {
		if v.Flow == flow && v.Pin == pin {
			return v
		}
	}
	return backend.VersionCount{}
}
