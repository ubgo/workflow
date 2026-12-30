package backendtest

import (
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

func init() {
	register("limits/run-stopped-by-its-child-wins-its-slot-again", limitsStopped)
	register("limits/resumed-run-wins-its-slot-again", limitsResumed)
	register("limits/parked-holder-keeps-its-slot", limitsParked)
	register("limits/refused-on-another-key-hides-no-waiter", limitsTwoKeys)
}

// limitsStopped: a run that stopped as changed because of its child gave its
// slot back like any stopped run, whoever stopped it. When an act on the child
// makes it due again it waits for a slot beside the run that took its place:
// the cap holds, for the parent and for the runs above it.
func limitsStopped(t *testing.T, h Harness) {
	for name, act := range childActs {
		for _, holder := range []string{"mid", "top"} {
			t.Run(name+"/"+holder, func(t *testing.T) {
				f := newFixture(t, h)
				f.limiter()
				key := journal.LimitKey{Key: "conv:1", Max: 1}
				pass := map[string]backend.Claimed{}
				claim := func(flow string, id workflow.RunID) {
					c := f.claimOne(flow, id)
					pass[flow] = c
					if flow == holder && !f.admit(c, nil, key) {
						t.Fatal("the first run of the key was refused")
					}
				}
				claim("top", f.one("top"))
				mid := f.callTo(pass["top"], "pay#0", "mid", "m", nil).ID
				f.park(pass["top"], "pay#0", "m")
				claim("mid", mid)
				child := f.callTo(pass["mid"], "pay#0", "child", "k", nil).ID
				f.park(pass["mid"], "pay#0", "k")
				f.childChanged("child", child)

				other := f.claimOne("other", f.one("other"))
				if !f.admit(other, nil, key) {
					t.Fatalf("a run of the key was refused while its holder stands changed")
				}
				act(f, child)
				again := f.claimOne(holder, pass[holder].Row.ID)
				if f.admit(again, nil, key) {
					t.Fatalf("after the child's %s two runs hold a key of 1", name)
				}
				if cs := f.claim("n1", 10, holder); len(cs) != 0 {
					t.Fatal("claim took the run that waits for the slot")
				}
				f.done(other)
				if !f.admit(f.claimOne(holder, again.Row.ID), nil, key) {
					t.Fatal("the run was refused after the slot was given back")
				}
			})
		}
	}
}

// limitsResumed: a failed or changed run gives its slot back when it settles,
// so another run of the key goes on, and wins it again when a resume makes it
// due.
func limitsResumed(t *testing.T, h Harness) {
	f := newFixture(t, h)
	lim := f.limiter()
	for _, s := range []workflow.RunStatus{journal.RunFailed, journal.RunChanged} {
		key := journal.LimitKey{Key: "acct:" + string(s), Max: 1}
		c := f.claimOne("lr", f.one("lr"))
		if !f.admit(c, nil, key) {
			t.Fatal("the first run of the key was refused")
		}
		f.no("put", f.be.Put(f.ctx, c.Row.ID, c.Lease, rec("a#0", journal.StatusDone)))
		f.settle(c, journal.Settlement{Status: s})
		if n, _, err := lim.Holding(f.ctx, key.Key); err != nil || n != 0 {
			t.Fatalf("a %s run holds %d slots (%v), want none", s, n, err)
		}
		other := f.claimOne("lr", f.one("lr"))
		if !f.admit(other, nil, key) {
			t.Fatalf("a %s run still holds its slot", s)
		}
		f.no("resume", only(f.be.Resume(f.ctx, c.Row.ID)))
		if f.admit(f.claimOne("lr", c.Row.ID), nil, key) {
			t.Fatalf("a resumed %s run was admitted beside the holder of a key of 1", s)
		}
		f.done(other)
		again := f.claimOne("lr", c.Row.ID)
		if !f.admit(again, nil, key) {
			t.Fatalf("the resumed run was refused after the slot was given back")
		}
		f.done(again)
	}
}

// limitsParked: a run that waits keeps its slot, so it counts as a holder and
// a start that skips when full makes no run; under ReleaseWhileWaiting it
// gives the slot back and does not count.
func limitsParked(t *testing.T, h Harness) {
	for _, release := range []bool{false, true} {
		f := newFixture(t, h)
		lim := f.limiter()
		key := journal.LimitKey{Key: "conv:1", Max: 1, ReleaseWhileWaiting: release}
		nr := newRun("lp", "")
		nr.Limits = []journal.LimitKey{key}
		id := f.create(nr)[0]
		c := f.claimOne("lp", id)
		if !f.admit(c, nil, key) {
			t.Fatal("the first run of the key was refused")
		}
		f.settle(c, journal.Settlement{Status: journal.RunWaiting, DueAt: f.now().Add(time.Hour)})
		want := map[bool]int{false: 1, true: 0}[release]
		if n, _, err := lim.Holding(f.ctx, key.Key); err != nil || n != want {
			t.Fatalf("a waiting run with ReleaseWhileWaiting %v counts as %d holders (%v), want %d", release, n, err, want)
		}
		skip := newRun("lp", "")
		skip.Limits = []journal.LimitKey{{Key: key.Key, Max: 1, SkipWhenFull: true}}
		_, err := f.createOne(skip)
		if release {
			f.no("a start beside a waiting run that released its slot", err)
			continue
		}
		f.is("a start beside a waiting holder", err, workflow.ErrSkipped)
	}
}

// limitsTwoKeys: a waiter that is let through on the freed key and refused on
// its second one waits for that one now: the others waiting on the first key
// get their turn beside its free slot, and it gets its own when the second is
// given back.
func limitsTwoKeys(t *testing.T, h Harness) {
	f := newFixture(t, h)
	a, b := journal.LimitKey{Key: "acct:1", Max: 1}, journal.LimitKey{Key: "bank:1", Max: 1}
	holds := func(flow string, k journal.LimitKey) backend.Claimed {
		c := f.claimOne(flow, f.one(flow))
		if !f.admit(c, nil, k) {
			t.Fatalf("the first run of %s was refused", k.Key)
		}
		return c
	}
	inA, inB := holds("tka", a), holds("tkb", b)
	both := f.one("tkboth")
	if f.admit(f.claimOne("tkboth", both), nil, a, b) {
		t.Fatal("a full key admitted a run")
	}
	f.wait(10 * time.Millisecond)
	only := f.one("tkonly")
	if f.admit(f.claimOne("tkonly", only), nil, a) {
		t.Fatal("a full key admitted a run")
	}
	f.done(inA)
	if f.admit(f.claimOne("tkboth", both), nil, a, b) {
		t.Fatal("the run was admitted while its second key is full")
	}
	last := f.claimOne("tkonly", only)
	if !f.admit(last, nil, a) {
		t.Fatal("the run was refused beside a free slot")
	}
	f.done(inB)
	f.done(last)
	if !f.admit(f.claimOne("tkboth", both), nil, a, b) {
		t.Fatal("the run was refused though both its keys are free")
	}
}
