package backendtest

import (
	"errors"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// Two options that are each kept, while one of them changes: by a release, by an operator
// or from one start to the next. Each case says which of the two values counts for the
// runs that are there, and from when the other one does.
var pairCases = []testCase{
	{"pairs/a-key-is-kept-as-its-first-start-said", pairKeptKey},
	{"pairs/a-slot-counts-the-runs-that-name-it", pairSkipIfRunning},
	{"pairs/a-delayed-run-keeps-the-version-and-queue-of-its-start", pairDelayed},
	{"pairs/release-while-waiting-counts-from-the-next-admission", pairRelease},
}

// pairKeptKey: KeepKey changes between two starts of one key. The run is the first
// start's, so the key stays after its end when that one asked for it, and the second, which
// made no run, changes nothing.
func pairKeptKey(t *testing.T, h Harness) {
	for _, first := range []bool{true, false} {
		f := newFixture(t, h)
		start := func(keep bool) backend.Created {
			t.Helper()
			nr := newRun("pk", "order-1")
			nr.KeepKey = keep
			c, err := f.tryCreate(nr)
			f.noErr("start", err)
			return c
		}
		id := start(first).ID
		if c := start(!first); !c.Existing || c.ID != id {
			t.Fatalf("a start of the key of a live run: %+v, want the run %s", c, id)
		}
		f.done(f.claimOne("pk", id))
		if c := start(!first); c.Existing != first {
			t.Errorf("the first start had KeepKey %v, a later one %v: after the end a start finds the run: %v, want %v", first, !first, c.Existing, first)
		}
	}
}

// pairSkipIfRunning: a release gives a schedule SkipIfRunning while the run of a tick goes
// on, and a later one takes it away. The slot counts the runs that name it: that of
// the earlier tick does not, so one tick more starts beside it, and no other. A run that waits in
// a paused queue counts. A tick without the slot is skipped for none.
func pairSkipIfRunning(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.limiter()
	p := f.pauser()
	tick := func(skips bool) (workflow.RunID, error) {
		nr := newRun("ps", "")
		if skips {
			nr.Limits = []journal.LimitKey{{Key: "~schedule:ps/nightly", Max: 1, SkipWhenFull: true}}
		}
		c, err := f.tryCreate(nr)
		return c.ID, err
	}
	before, err := tick(false)
	f.noErr("a tick", err)
	f.claimOne("ps", before)
	f.noErr("pause", p.SetPaused(f.ctx, backend.PauseTarget{}, true))
	_, err = tick(true)
	f.noErr("the first tick with SkipIfRunning, beside a run that came without it", err)
	if _, err := tick(true); !errors.Is(err, workflow.ErrSkipped) {
		t.Errorf("the next tick, beside a run that waits in a paused queue: %v, want ErrSkipped", err)
	}
	_, err = tick(false)
	f.noErr("a tick of the release that took SkipIfRunning away", err)
}

// pairDelayed: a run is to start in two hours and names neither version nor queue. Before
// that a release brings version 2, and another queue for version 1 as well. The run has
// the version and the queue that were the flow's when it was made, and a run made after the
// release has the new ones.
func pairDelayed(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.need(backend.CapQueue)
	base := f.now()
	release := func(since time.Duration, vs ...backend.ServedVersion) {
		t.Helper()
		req := f.request("n1", 0)
		req.Flows["pd"] = backend.ServedFlow{Versions: vs, Since: base.Add(since)}
		_, _, err := f.be.Claim(f.ctx, req)
		f.noErr("claim", err)
	}
	made := func(due time.Time) workflow.RunID {
		t.Helper()
		nr := newRun("pd", "")
		nr.Version, nr.DueAt = 0, due
		return f.create(nr)[0]
	}
	release(time.Second, backend.ServedVersion{Version: 1, Queue: "old"})
	delayed := made(base.Add(2 * time.Hour))
	f.wait(time.Hour)
	release(time.Hour, backend.ServedVersion{Version: 1, Queue: "new"}, backend.ServedVersion{Version: 2, Queue: "new"})
	later := made(time.Time{})
	f.wait(time.Hour)
	for id, want := range map[workflow.RunID]struct {
		pin   int
		queue string
	}{delayed: {1, "old"}, later: {2, "new"}} {
		if r := f.get(id); r.Pin != want.pin || r.Queue != want.queue {
			t.Errorf("a run has version %d and queue %q, want %d and %q", r.Pin, r.Queue, want.pin, want.queue)
		}
	}
	old := func(r *backend.ClaimRequest) { r.Queues = []string{"old"} }
	if cs := f.claimWith("pd", old); len(cs) != 1 || cs[0].Row.ID != delayed {
		t.Errorf("a worker of the old queue took %v, want the delayed run %s", ids(cs), delayed)
	}
}

// pairRelease: a release adds ReleaseWhileWaiting, or takes it away, while a run waits with
// its slot. What its last admission said counts for it until it is admitted again.
func pairRelease(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.limiter()
	key := func(release bool) journal.LimitKey {
		return journal.LimitKey{Key: "acct:7", Max: 1, ReleaseWhileWaiting: release}
	}
	holds := func(when string, want bool) {
		t.Helper()
		_, n, err := f.limiter().Holders(f.ctx, "acct:7", 1)
		f.noErr("holders", err)
		if n != map[bool]int{true: 1}[want] {
			t.Errorf("%s: %d runs hold the slot; the run that waits holds it: want %v", when, n, want)
		}
	}
	id := f.holdAndPark("pr", key(false))
	holds("waiting, as its code without ReleaseWhileWaiting said", true)
	for _, release := range []bool{true, false} {
		c := f.claimOne("pr", id)
		if !f.admit(c, nil, key(release)) {
			t.Fatal("the run was refused beside no other")
		}
		holds("admitted again", true)
		f.settle(c, journal.Settlement{Status: journal.RunWaiting, DueAt: f.now()})
		holds("waiting after an admission with the new code", !release)
	}
}
