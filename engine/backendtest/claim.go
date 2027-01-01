package backendtest

import (
	"context"
	"fmt"
	"math"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

var claimCases = []testCase{
	{"claim/stale-lease-writes-nothing", claimStaleLease},
	{"claim/two-claimers-race", claimRace},
	{"claim/stalled-lease", claimStalled},
	{"claim/a-late-pass-goes-on-when-nobody-took-the-run", claimLate},
	{"claim/row-holds-the-lease", claimRow},
	{"claim/renew-moves-the-lease-end", claimRenewMoves},
	{"claim/holds-key-hash-and-needs-key", claimHolds},
	{"claim/a-need-nobody-has-hides-no-run", claimBehind},
	{"claim/queue-filter", claimQueue},
	{"claim/paused-queue-and-flow", claimPaused},
	{"claim/a-pause-lets-a-pass-finish", claimPausedPass},
	{"claim/none-goes-on-after-a-pause", claimPauseRace},
	{"claim/priority-order", claimPriority},
	{"claim/far-priorities", claimFarPriorities},
	{"claim/oldest-due-first", claimOrder},
	{"claim/max-0-records-the-node", claimMaxZero},
	{"claim/begun-says-where-the-run-is", claimBegun},
	{"claim/job-reclaims", claimReclaimsJob},
	{"claim/body-that-upgrades", claimUpgrade},
	{"claim/no-silence-beside-a-due-run", claimNotSilent},
}

// claimStaleLease: after a pass settles, its lease writes nothing: Put and
// Settle with it are ErrLeaseLost and the run stays as settled.
func claimStaleLease(t *testing.T, h Harness) {
	f := newFixture(t, h)
	id := f.createRun("c")
	c := f.claimOne("c", id)
	f.done(c)
	f.wantLeaseLost("Put", f.be.Put(f.ctx, id, c.Lease, rec("late#0", journal.StatusDone)))
	f.wantLeaseLost("Settle", errOf(f.be.Settle(f.ctx, c.Lease, journal.Settlement{Run: id, Status: journal.RunFailed})))
	f.wantStatus(id, journal.RunDone)
	if s, err := f.be.Snapshot(f.ctx, id); err != nil || len(s.Records) != 0 {
		t.Fatalf("snapshot after stale writes: %d records, %v", len(s.Records), err)
	}
}

// claimRace: many claimers at the same time take each due run exactly one time.
func claimRace(t *testing.T, h Harness) {
	f := newFixture(t, h)
	const runs, claimers = 40, 8
	for range runs {
		f.createRun("race")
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
	f := newFixture(t, h)
	id := f.createRun("s")
	a := f.claimOne("s", id)
	if err := f.be.Put(f.ctx, id, a.Lease, rec("charge#0", journal.StatusRunning)); err != nil {
		t.Fatal(err)
	}
	if cs := f.claim("n2", 10, "s"); len(cs) != 0 {
		t.Fatalf("a live lease was claimed again")
	}
	f.wait(f.lease + f.lease/4)
	b := f.claimOne("s", id)
	f.wantLeaseLost("Put", f.be.Put(f.ctx, id, a.Lease, rec("charge#0", journal.StatusDone)))
	f.wantLeaseLost("Settle", errOf(f.be.Settle(f.ctx, a.Lease, journal.Settlement{Run: id, Status: journal.RunDone})))
	s, err := f.be.Snapshot(f.ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if len(s.Records) != 1 || s.Records[0].Status != journal.StatusRunning || s.Records[0].Reclaims != 1 {
		t.Fatalf("after the reclaim: %+v, want charge#0 running with 1 reclaim", s.Records)
	}
	f.done(b)
	f.wantStatus(id, journal.RunDone)
}

// claimLate: the process of a pass stood still until its lease was over, and no other
// worker asked for the run since. The lease is the current one still, so the pass writes
// on and ends: a refusal would throw its work away, and the next claim would do it again.
func claimLate(t *testing.T, h Harness) {
	f := newFixture(t, h)
	late := func() backend.Claimed {
		t.Helper()
		c := f.claimOne("lt", f.createRun("lt"))
		f.wait(f.lease + f.lease/4)
		return c
	}
	c := late()
	f.noErr("a late Put", f.be.Put(f.ctx, c.Row.ID, c.Lease, rec("charge#0", journal.StatusDone)))
	f.settle(c, journal.Settlement{Status: journal.RunDone})
	if s, err := f.be.Snapshot(f.ctx, c.Row.ID); err != nil || len(s.Records) != 1 {
		t.Fatalf("after a late Put and Settle: %+v, %v; want the run done with its record", s.Records, err)
	}
	f.wantStatus(c.Row.ID, journal.RunDone)

	c = late()
	if cr := f.callTo(c, "pay#0", "kid", "k", nil); cr.Existing {
		t.Fatalf("a late start of a child answers %+v, want a new run", cr)
	}
	f.done(c)

	c = late()
	if backend.Has(f.be, backend.CapLimits) && !f.admit(c, nil, journal.LimitKey{Key: "acct:late", Max: 1}) {
		t.Fatal("a late Admit under a key with room was refused")
	}
	f.done(c)

	c = late()
	if stop, err := f.be.Renew(f.ctx, c.Row.ID, c.Lease, f.lease); err != nil || stop {
		t.Fatalf("a late Renew: cancel %v, %v; want false, nil", stop, err)
	}
	if cs := f.claim("n2", 10, "lt"); len(cs) != 0 {
		t.Fatalf("a run whose lease was renewed late was claimed: %v", ids(cs))
	}
	f.done(c)
}

// claimRow: a claimed run is running, and its row names the node and the
// lease's end by the backend's clock; both are gone when the pass is over.
func claimRow(t *testing.T, h Harness) {
	f := newFixture(t, h)
	id := f.createRun("cw")
	before := f.now()
	c := f.claimOne("cw", id)
	after := f.now()
	for _, r := range []backend.RunRow{c.Row, f.get(id)} {
		f.check("a claimed run's row", r, fact{"status", r.Status == journal.RunRunning}, fact{"node", r.Node == "n1"},
			fact{"lease end", !r.LeaseEnd.Before(before.Add(f.lease)) && !r.LeaseEnd.After(after.Add(f.lease))})
	}
	if c.Body != 1 || c.Lease.Token == "" {
		t.Fatalf("the claim gave body %d under lease %q, want body 1 and a token", c.Body, c.Lease.Token)
	}
	f.done(c)
	if r := f.get(id); r.Node != "" || !r.LeaseEnd.IsZero() {
		t.Fatalf("a done run's row still names node %q and lease end %v", r.Node, r.LeaseEnd)
	}
}

// claimRenewMoves: Renew moves the end of the lease to Now()+d. Past the first
// end and before the new one another claim takes nothing; past the new end it
// takes the run. A Renew that only compares the token lets two workers run one
// pass at the same time.
func claimRenewMoves(t *testing.T, h Harness) {
	f := newFixture(t, h)
	id := f.createRun("rn")
	a := f.claimOne("rn", id)
	f.wait(f.lease / 2)
	cancel, err := f.be.Renew(f.ctx, id, a.Lease, f.lease)
	if err != nil || cancel {
		t.Fatalf("renew: cancel %v, %v; want false, nil", cancel, err)
	}
	f.wait(f.lease/2 + f.lease/4) // past the first end (L), before the renewed one (1.5 L)
	if cs := f.claim("n2", 10, "rn"); len(cs) != 0 {
		t.Fatal("a renewed lease was claimed again at its first end: the renewal did not move the lease end")
	}
	if _, err := f.be.Renew(f.ctx, id, a.Lease, f.lease); err != nil {
		t.Fatalf("a second renewal inside the renewed lease: %v", err)
	}
	f.wait(f.lease + f.lease/4)
	b := f.claimOne("rn", id)
	f.wantLeaseLost("Renew", func() error { _, err := f.be.Renew(f.ctx, id, a.Lease, f.lease); return err }())
	f.done(b)
}

// claimHolds: a run whose keys use a keyed hash is taken only by a worker whose
// Holds says yes to "hash:<id>", and a run given back with NeedsKey only by one
// that says yes to every named value. A worker with several keys takes the runs
// of each. A run that needs nothing asks nothing.
func claimHolds(t *testing.T, h Harness) {
	f := newFixture(t, h)
	nr := newRun("hk", "")
	nr.KeyHash = "hmac-sha256/k1"
	id := f.create(nr)[0]
	if cs := f.claim("n1", 10, "hk"); len(cs) != 0 {
		t.Fatal("a worker without hash:k1 took a run keyed under hmac-sha256/k1")
	}
	cs := f.claimWith("hk", holding("hash:k1"))
	if len(cs) != 1 || cs[0].Row.ID != id {
		t.Fatalf("a worker holding hash:k1 took %v, want %s", ids(cs), id)
	}
	if _, err := f.be.Settle(f.ctx, cs[0].Lease, journal.Settlement{Run: id, Abandon: true, NeedsKey: []string{"seal:s1"}}); err != nil {
		t.Fatal(err)
	}
	if got := f.get(id).NeedsKey; !slices.Contains(got, "seal:s1") {
		t.Fatalf("the row's NeedsKey is %v, want it to name seal:s1", got)
	}
	if cs := f.claimWith("hk", holding("hash:k1")); len(cs) != 0 {
		t.Fatal("a worker without seal:s1 took a run given back for it")
	}
	if cs := f.claimWith("hk", holding("seal:s1")); len(cs) != 0 {
		t.Fatal("a worker without hash:k1 took a run given back for seal:s1: it still needs both")
	}
	cs = f.claimWith("hk", holding("hash:k1", "seal:s1"))
	if len(cs) != 1 || cs[0].Row.ID != id {
		t.Fatalf("a worker holding seal:s1 took %v, want %s", ids(cs), id)
	}
	var keyed []workflow.RunID
	for _, key := range []string{"k1", "k2"} { // before and after the hash key was changed
		nr := newRun("rot", "")
		nr.KeyHash = "hmac-sha256/" + key
		keyed = append(keyed, f.create(nr)...)
	}
	if cs := f.claimWith("rot", holding("hash:k2")); len(cs) != 1 || cs[0].Row.ID != keyed[1] {
		t.Fatalf("a worker holding hash:k2 alone took %v, want %s", ids(cs), keyed[1])
	}
	if cs := f.claimWith("rot", holding("hash:k2", "hash:k1")); len(cs) != 1 || cs[0].Row.ID != keyed[0] {
		t.Fatalf("a worker holding the retired key hash:k1 too took %v, want %s", ids(cs), keyed[0])
	}
	// a scheme that is none of the two names no key; its worker finds out
	for _, scheme := range []string{"md5", "hmac-sha512/k1"} {
		f := newFixture(t, h) // alone there: a claim may ask what the other runs of the store need
		nr := newRun("other", "")
		nr.KeyHash = scheme
		id := f.create(nr)[0]
		ask := func(need string) bool {
			t.Errorf("a run keyed under %s needs nothing: asked for %q", scheme, need)
			return false
		}
		if cs := f.claimWith("other", func(r *backend.ClaimRequest) { r.Holds = ask }); len(cs) != 1 || cs[0].Row.ID != id {
			t.Fatalf("of a run keyed under %s a worker took %v, want %s", scheme, ids(cs), id)
		}
	}
}

// claimBehind: many older runs need a key the worker does not have, each of
// several. A claim of one run still finds the one behind them that it can open.
func claimBehind(t *testing.T, h Harness) {
	f := newFixture(t, h)
	for i := range 60 {
		nr := newRun("hb", "")
		nr.KeyHash = fmt.Sprintf("hmac-sha256/gone-%d", i%3)
		f.create(nr)
	}
	f.wait(time.Second)
	nr := newRun("hb", "")
	nr.KeyHash = "hmac-sha256/k1"
	id := f.create(nr)[0]
	cs := f.claimWith("hb", func(r *backend.ClaimRequest) { r.Max = 1; holding("hash:k1")(r) })
	if len(cs) != 1 || cs[0].Row.ID != id {
		t.Fatalf("behind 60 runs it cannot open the worker took %v, want %s", ids(cs), id)
	}
}

// claimQueue: a claim that names queues takes runs of those queues only.
func claimQueue(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.need(backend.CapQueue)
	a, _ := f.createInQueue("qf", "a"), f.createInQueue("qf", "b")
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
	f.need(backend.CapQueue)
	p := f.pauser()
	set := func(tg backend.PauseTarget, on bool) {
		t.Helper()
		if err := p.SetPaused(f.ctx, tg, on); err != nil {
			t.Fatal(err)
		}
	}
	slow, fast := f.createInQueue("pz", "slow"), f.createInQueue("pz", "fast")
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

// claimPausedPass: a pause keeps nobody from ending what has begun. The pass of a paused
// flow in a paused queue renews its lease, saves and ends.
func claimPausedPass(t *testing.T, h Harness) {
	f := newFixture(t, h)
	p := f.pauser()
	id := f.createRun("pp")
	c := f.claimOne("pp", id)
	f.noErr("pause the flow", p.SetPaused(f.ctx, backend.PauseTarget{Flow: "pp"}, true))
	f.noErr("pause the queue", p.SetPaused(f.ctx, backend.PauseTarget{}, true))
	f.wait(f.lease / 2)
	stop, err := f.be.Renew(f.ctx, id, c.Lease, f.lease)
	if err != nil || stop {
		t.Fatalf("a renewal under a pause: cancel %v, %v; want false, nil", stop, err)
	}
	f.wait(f.lease * 3 / 4) // past the first end, before the renewed one
	f.noErr("unpause the flow", p.SetPaused(f.ctx, backend.PauseTarget{Flow: "pp"}, false))
	f.noErr("unpause the queue", p.SetPaused(f.ctx, backend.PauseTarget{}, false))
	if cs := f.claim("n2", 10, "pp"); len(cs) != 0 {
		t.Fatal("the run was claimed again: its renewal under the pause did not count")
	}
	f.noErr("pause the flow", p.SetPaused(f.ctx, backend.PauseTarget{Flow: "pp"}, true))
	f.noErr("a put under a pause", f.be.Put(f.ctx, id, c.Lease, rec("step#0", journal.StatusDone)))
	f.done(c)
	f.wantStatus(id, journal.RunDone)
}

// claimPauseRace: when SetPaused has returned, no claim that began before it takes a run
// any more. An operator who paused a flow believes that nothing of it starts.
func claimPauseRace(t *testing.T, h Harness) {
	const claimers, runs, more = 3, 300, 5
	for range 10 {
		f := newFixture(t, h)
		p, qr := f.pauser(), f.querier()
		all := make([]backend.NewRun, runs)
		for i := range all {
			all[i] = newRun("pr", "")
		}
		f.create(all...)
		var wg sync.WaitGroup
		var once sync.Once
		first, looked := make(chan struct{}), make(chan struct{})
		for i := range claimers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer once.Do(func() { close(first) })
				for left := more; left > 0; {
					select {
					case <-looked:
						left--
					default:
					}
					if _, _, err := f.be.Claim(f.ctx, f.request(fmt.Sprint("n", i), 1, "pr")); err != nil {
						t.Errorf("claim: %v", err)
						return
					}
					once.Do(func() { close(first) })
				}
			}()
		}
		<-first
		err := p.SetPaused(f.ctx, backend.PauseTarget{Flow: "pr"}, true)
		q := backend.RunQuery{Flow: "pr", Statuses: []workflow.RunStatus{journal.RunRunning}, Limit: runs}
		was, qerr := qr.Query(f.ctx, q)
		close(looked)
		wg.Wait()
		f.noErr("pause", err)
		f.noErr("query", qerr)
		is, err := qr.Query(f.ctx, q)
		f.noErr("query", err)
		if len(is.Runs) != len(was.Runs) {
			t.Fatalf("%d runs had begun when the pause was set, and %d once the claims were over", len(was.Runs), len(is.Runs))
		}
		if len(was.Runs) < runs {
			return
		}
	}
	t.Fatalf("each time every one of %d runs was claimed before the pause: the case shows nothing", runs)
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
	// Six runs, the lowest first: a claim that ignores priority gets the order
	// right by chance one time in 720.
	for p := range 6 {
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

// claimFarPriorities: the order holds to the ends of int: a backend loses none of a
// priority's bits, and one that keeps the negated number has it for each that the engine
// sends, which is never math.MinInt.
func claimFarPriorities(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.need(backend.CapPriority)
	ends := []int{math.MinInt + 1, math.MinInt + 2, -1, 0, 1, math.MaxInt - 1, math.MaxInt}
	var want, order []workflow.RunID
	for _, p := range ends { // the lowest first, as in claim/priority-order
		nr := newRun("pf", "")
		nr.Priority = p
		want = slices.Insert(want, 0, f.create(nr)[0])
	}
	for range want {
		cs := f.claim("n1", 1, "pf")
		if len(cs) != 1 {
			t.Fatalf("claim of one took %d runs", len(cs))
		}
		order = append(order, cs[0].Row.ID)
	}
	if !slices.Equal(order, want) {
		t.Fatalf("claim order %v, want %v (priorities %v, from the last)", order, want, ends)
	}
}

// claimOrder: among runs of one priority the one due first is taken first.
func claimOrder(t *testing.T, h Harness) {
	f := newFixture(t, h)
	var want, got []workflow.RunID
	for range 6 {
		want = append(want, f.createRun("or"))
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

// claimMaxZero: Max 0 takes no run and records the node, so the version it
// serves counts as served.
func claimMaxZero(t *testing.T, h Harness) {
	f := newFixture(t, h)
	id := f.createRun("mz")
	if v := f.versionCount("mz", 1); v.Served {
		t.Fatal("version 1 is served before any node claimed")
	}
	if cs := f.claim("n1", 0, "mz"); len(cs) != 0 {
		t.Fatalf("Max 0 took %d runs", len(cs))
	}
	f.wantStatus(id, journal.RunQueued)
	if v := f.versionCount("mz", 1); !v.Served || v.Runs != 1 {
		t.Fatalf("after a Max 0 claim the count is %+v, want 1 run, served", v)
	}
}

// claimBegun: Claimed.Begun tells the pass its run's identity, its input and how
// many records it has. A pass that is told 0 never reads the journal, so a wrong
// count loses the history.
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
	f.check("the first pass", b, fact{"count", b.Count == 0}, fact{"instance", b.Instance == nr.Instance && b.FirstInstance == nr.Instance},
		fact{"generation", b.Generation == 1 && b.Attempt == 1}, fact{"pin", b.Pin == 1 && b.Version == 1}, fact{"key hash", b.KeyHash == nr.KeyHash},
		fact{"input", string(b.Input) == string(nr.Input) && b.Codec == nr.Codec && b.Writer == nr.Writer}, fact{"key", b.Key == nr.Key},
		fact{"labels", b.Labels["tenant"] == nr.Labels["tenant"]}, fact{"timeout start", !b.TimeoutFrom.IsZero()}, fact{"tries", b.BodyTries == 0})
	f.settle(c, journal.Settlement{Status: journal.RunQueued, DueAt: f.now(), BodyTries: 1, BodyErr: &journal.SavedError{Msg: "no"}})
	c = f.claimOne("bg", id)
	if c.Begun.BodyTries != 1 {
		t.Fatalf("a job's second try is told %d tries ended, want 1", c.Begun.BodyTries)
	}
	f.noErr("put", f.be.Put(f.ctx, id, c.Lease, rec("a#0", journal.StatusDone)))
	f.noErr("deliver", errOf(f.be.Deliver(f.ctx, id, journal.Record{ID: "go", Output: []byte(`1`)})))
	f.settle(c, journal.Settlement{Status: journal.RunWaiting})
	c = f.claimOne("bg", id)
	if c.Begun.Count != 2 || c.Row.Records != 2 {
		t.Fatalf("after one record and one signal the pass is told %d, the row %d; want 2", c.Begun.Count, c.Row.Records)
	}
}

// claimReclaimsJob: a plain job whose worker died counts a reclaim of its
// body; one given back counts none, since nobody died.
func claimReclaimsJob(t *testing.T, h Harness) {
	f := newFixture(t, h)
	id := f.createRun("rj")
	c := f.claimOne("rj", id)
	f.settle(c, journal.Settlement{Abandon: true})
	c = f.claimOne("rj", id)
	if c.Begun.BodyReclaims != 0 {
		t.Fatalf("a job given back counts %d reclaims, want 0", c.Begun.BodyReclaims)
	}
	f.wait(f.lease + f.lease/4)
	c = f.claimOne("rj", id)
	if c.Begun.BodyReclaims != 1 {
		t.Fatalf("a job whose lease ended counts %d reclaims, want 1", c.Begun.BodyReclaims)
	}
	// How the last try ended comes with the claim: a job that is past its
	// Until has nothing else to say why it failed.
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
	id := f.createRun("up")
	if cs := f.claimAs("n1", "up", 10, backend.ServedVersion{Version: 2}); len(cs) != 0 {
		t.Fatal("a worker with version 2 alone took a run pinned to 1")
	}
	upgrades := backend.ServedVersion{Version: 3, UpgradeFrom: 1}
	cs := f.claimAs("n1", "up", 10, backend.ServedVersion{Version: 2}, upgrades)
	if len(cs) != 1 || cs[0].Row.ID != id || cs[0].Body != 3 || cs[0].Row.Pin != 1 {
		t.Fatalf("a worker whose version 3 upgrades from 1 took %+v, want run %s with body 3, pinned to 1", cs, id)
	}
	f.settle(cs[0], journal.Settlement{Abandon: true})
	if !f.versionCount("up", 1).Served {
		t.Fatal("version 1 is not served, though a live node has a body that upgrades from it")
	}
	cs = f.claimAs("n1", "up", 10, backend.ServedVersion{Version: 1}, upgrades)
	if len(cs) != 1 || cs[0].Body != 1 {
		t.Fatalf("a worker with bodies 1 and 3 took %+v, want body 1", cs)
	}
}

// claimNotSilent: a claim that cannot look for due runs, here since its ctx is over, hands out
// the run or says what went wrong. Nothing and no error means that no run is due, and
// Engine.Idle ends by it.
func claimNotSilent(t *testing.T, h Harness) {
	f := newFixture(t, h)
	id := f.createRun("due")
	over, cancel := context.WithCancel(f.ctx)
	cancel()
	cs, _, err := f.be.Claim(over, f.request("n1", 1, "due"))
	if err == nil && len(cs) != 1 {
		t.Fatalf("a run is due, and the claim answered %d runs and no error", len(cs))
	}
	if err != nil {
		f.claimOne("due", id)
	}
}
