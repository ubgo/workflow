package backendtest

import (
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// Promises that lie between the other tables: a store can keep each of those and break one of
// these.
var promiseCases = []testCase{
	{"promises/a-delayed-start-counts-its-timeout-from-its-due-time", promisedTimeout},
	{"promises/a-put-leaves-a-pause-and-the-last-tick", promisedSchedule},
	{"promises/a-pause-covers-what-becomes-due-under-it", promisedPause},
	{"promises/a-waiter-nobody-serves-hides-no-other", promisedParts},
	{"promises/a-kept-key-stays-after-a-cancel", promisedKeptKey},
	{"promises/a-signal-under-an-operator-wakes-the-run", promisedSignal},
	{"promises/a-pass-is-told-the-choices-of-the-reset", promisedChoices},
	{"promises/slow-writes-and-snoozes-are-counted", promisedCounts},
}

// promisedTimeout: a run that is to start in two hours counts its Timeout from then. Counted
// from its start, a run with a Timeout of an hour is over before its first pass.
func promisedTimeout(t *testing.T, h Harness) {
	f := newFixture(t, h)
	nr := newRun("gt", "")
	nr.DueAt = f.now().Add(2 * time.Hour)
	id := f.create(nr)[0]
	f.wait(2 * time.Hour)
	if got := f.claimOne("gt", id).Begun.TimeoutFrom; got.Before(nr.DueAt.Truncate(time.Microsecond)) {
		t.Fatalf("the timeout of a run that was to start at %v counts from %v", nr.DueAt, got)
	}
}

// promisedSchedule: code with a higher revision, and an operator, change what a schedule does.
// Neither ends a pause that a person set, and the last tick stays known.
func promisedSchedule(t *testing.T, h Harness) {
	f := newFixture(t, h)
	sc := f.scheduler()
	tick, next := f.now().Add(-time.Second).Truncate(time.Second), f.now().Add(time.Hour).Truncate(time.Second)
	f.noErr("declare", sc.PutSchedule(f.ctx, schedRow(1, "0 2 * * *", "h1", tick), false))
	if ok, err := sc.Advance(f.ctx, f.schedule(), next, tick, "r_tick"); !ok || err != nil {
		t.Fatalf("setting: advance: %v, %v", ok, err)
	}
	f.noErr("pause", sc.SetSchedulePaused(f.ctx, "sc", "nightly", true))
	for _, put := range []struct {
		rev int
		op  bool
	}{{2, false}, {0, true}} {
		f.noErr("put", sc.PutSchedule(f.ctx, schedRow(put.rev, "0 3 * * *", "h2", next), put.op))
		if r := f.schedule(); r.Def.Spec.Expr != "0 3 * * *" || !r.Paused || !r.LastTick.Equal(tick) || r.LastRun != "r_tick" {
			t.Fatalf("a paused schedule put again (operator %v): %q, paused %v, last tick %v of %q; want the new times, paused, %v of r_tick",
				put.op, r.Def.Spec.Expr, r.Paused, r.LastTick, r.LastRun, tick)
		}
	}
}

// promisedPause: a pause covers the runs that become due while it is set, and not only those
// that were queued when it was: one started under it, one that gets its signal, one whose
// sleep is over, one that is resumed, and one whose worker dies.
func promisedPause(t *testing.T, h Harness) {
	for _, target := range []backend.PauseTarget{{Flow: "gp"}, {}} {
		f := newFixture(t, h)
		p := f.pauser()
		sleeps := f.createRun("gp")
		f.settle(f.claimOne("gp", sleeps), journal.Settlement{Status: journal.RunWaiting, DueAt: f.now().Add(time.Minute)})
		waits := f.createRun("gp")
		f.settle(f.claimOne("gp", waits), journal.Settlement{Status: journal.RunWaiting, Waits: []journal.Waiting{{Kind: journal.KindWait, Key: "ok#0", Signal: "ok"}}})
		failed := f.createRun("gp")
		c := f.claimOne("gp", failed)
		f.noErr("put", f.be.Put(f.ctx, failed, c.Lease, rec("a#0", journal.StatusDone))) // a plain job is not resumed
		f.settle(c, journal.Settlement{Status: journal.RunFailed})
		dead := f.createRun("gp")
		f.claimOne("gp", dead)

		f.noErr("pause", p.SetPaused(f.ctx, target, true))
		started := f.createRun("gp")
		f.noErr("deliver", errOf(f.be.Deliver(f.ctx, waits, journal.Record{ID: "ok", Output: []byte(`1`)})))
		f.noErr("resume", errOf(f.be.Resume(f.ctx, failed)))
		f.wait(2 * time.Minute)
		if cs := f.claim("n2", 10, "gp"); len(cs) != 0 {
			names := map[workflow.RunID]string{sleeps: "slept", waits: "got its signal", failed: "was resumed", dead: "had a worker that died", started: "was started under the pause"}
			for _, c := range cs {
				t.Errorf("under the pause %+v a claim took the run that %s", target, names[c.Row.ID])
			}
			t.FailNow()
		}
		f.noErr("end the pause", p.SetPaused(f.ctx, target, false))
		if cs := f.claim("n2", 10, "gp"); len(cs) != 5 {
			t.Fatalf("after the pause %+v a claim took %d runs, want all 5", target, len(cs))
		}
	}
}

// promisedParts: runs of one flow wait for a key. Nobody serves the queue of the first one, and
// nobody has the key of the second. The free slot goes to the third all the same.
func promisedParts(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.limiter()
	f.need(backend.CapQueue)
	key := journal.LimitKey{Key: "acct:7", Max: 1}
	holder := f.claimOne("holder", f.createRun("holder"))
	if !f.admit(holder, nil, key) {
		t.Fatal("setting: the first run was refused")
	}
	var last workflow.RunID
	for _, edit := range []func(*backend.NewRun){
		func(r *backend.NewRun) { r.Queue = "nobody" },
		func(r *backend.NewRun) { r.KeyHash = "hmac-sha256/gone" },
		func(*backend.NewRun) {},
	} {
		r := newRun("job", "")
		r.Limits = []journal.LimitKey{key}
		edit(&r)
		last = f.create(r)[0]
		f.wait(time.Millisecond)
	}
	refused := 0
	for range 3 { // a worker that serves every queue and has every key
		for _, c := range f.claimWith("job", holding("hash:gone")) {
			if f.admit(c, nil, key) {
				t.Fatal("setting: a run was admitted past a full limit")
			}
			refused++
		}
	}
	if refused == 0 || f.get(last).FullKey != key.Key {
		t.Fatalf("setting: %d refusals, and the third run waits for %q", refused, f.get(last).FullKey)
	}
	f.done(holder)
	cs := f.claimWith("job", func(r *backend.ClaimRequest) { r.Queues = []string{""} })
	if len(cs) != 1 || cs[0].Row.ID != last {
		t.Fatalf("beside a free slot a claim took %v, want %s: the waiters before it are served by nobody", ids(cs), last)
	}
	if !f.admit(cs[0], nil, key) {
		t.Fatal("the run was refused beside a free slot")
	}
}

// promisedKeptKey: a key started with KeepKey names its run also after a cancel, so a start that
// is sent again makes no second run.
func promisedKeptKey(t *testing.T, h Harness) {
	f := newFixture(t, h)
	start := func() backend.Created {
		t.Helper()
		nr := newRun("gk", "order-1")
		nr.KeepKey = true
		c, err := f.tryCreate(nr)
		f.noErr("create", err)
		return c
	}
	first := start()
	f.cancel("a queued run", first.ID, true, nil)
	if again := start(); !again.Existing || again.ID != first.ID || again.Status != journal.RunCancelled {
		t.Fatalf("a start of a kept key whose run was cancelled: %+v, want the cancelled run %s", again, first.ID)
	}
}

// promisedSignal: a signal comes while an operator holds a run that waits for it. The run is
// due once the operator gives it back, and once the lease of one who died is over.
func promisedSignal(t *testing.T, h Harness) {
	for _, dies := range []bool{false, true} {
		f := newFixture(t, h)
		id := f.createRun("gs")
		f.settle(f.claimOne("gs", id), journal.Settlement{Status: journal.RunWaiting, Waits: []journal.Waiting{{Kind: journal.KindWait, Key: "ok#0", Signal: "ok"}}})
		lease := f.operatorLease(id)
		f.noErr("deliver", errOf(f.be.Deliver(f.ctx, id, journal.Record{ID: "ok", Output: []byte(`1`)})))
		if dies {
			f.wait(pastOperatorLease)
		} else {
			f.noErr("give back", errOf(f.be.Settle(f.ctx, lease, journal.Settlement{Run: id, Abandon: true})))
		}
		if cs := f.claim("n1", 10, "gs"); len(cs) != 1 || cs[0].Row.ID != id {
			t.Fatalf("operator died %v: a claim took %v, want the run whose signal is there", dies, ids(cs))
		}
	}
}

// promisedChoices: the pass after a reset makes the calls again with the choices of the reset.
func promisedChoices(t *testing.T, h Harness) {
	for _, on := range []bool{true, false} {
		f := newFixture(t, h)
		fam := f.family(nil)
		f.done(f.claimOne("child", fam.child))
		f.reset(fam.parent, journal.ResetRequest{From: "pay#0", KeepDone: on, DropSignals: on})
		if b := f.claimOne("parent", fam.parent).Begun; b.KeepDone != on || b.DropSignals != on {
			t.Fatalf("after a reset with both choices %v the pass is told KeepDone %v, DropSignals %v", on, b.KeepDone, b.DropSignals)
		}
	}
}

// promisedCounts: what stops a job that goes round for ever is counted over its passes.
func promisedCounts(t *testing.T, h Harness) {
	f := newFixture(t, h)
	id := f.createRun("gc")
	for n := range 3 {
		c := f.claimOne("gc", id)
		if c.Begun.SlowWrites != n {
			t.Fatalf("pass %d is told of %d writes that were too big, want %d", n+1, c.Begun.SlowWrites, n)
		}
		f.settle(c, journal.Settlement{Abandon: true, TooSlow: true})
	}
	f.settle(f.claimOne("gc", id), journal.Settlement{Status: journal.RunQueued, DueAt: f.now(), BodySnoozes: 1, BodyErr: &journal.SavedError{Msg: "later"}})
	if b := f.claimOne("gc", id).Begun; b.BodySnoozes != 1 || b.SlowWrites != 0 {
		t.Fatalf("after one snooze the pass is told of %d snoozes and %d writes, want 1 and 0", b.BodySnoozes, b.SlowWrites)
	}
}
