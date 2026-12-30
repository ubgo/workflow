package backendtest

import (
	"fmt"
	"testing"

	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

func init() {
	register("create/version-0-takes-the-current", createCurrent)
	register("create/version-0-takes-the-defaults", createDefaults)
	register("create/version-0-follows-a-ramp", createRamp)
}

// ref is a start that names no version: a Ref start, or with tick a
// schedule's.
func ref(flow string, tick bool) backend.NewRun {
	nr := newRun(flow, "")
	nr.Version = 0
	if tick {
		nr.Key, nr.LibraryKey, nr.Tick = "tick:"+string(nr.ID), true, start
	}
	return nr
}

// versioner is the backend's FlowVersioner, or the case is skipped.
func (f *fixture) versioner() backend.FlowVersioner {
	f.t.Helper()
	f.need(backend.CapFlowVersions)
	return f.be.(backend.FlowVersioner)
}

// versions reads a flow's version row.
func (f *fixture) versions(flow string) backend.FlowVersions {
	f.t.Helper()
	v, err := f.versioner().FlowVersion(f.ctx, backend.FlowVersionOp{Flow: flow})
	f.no("read flow versions", err)
	return v
}

// change writes a flow's version row on its current revision.
func (f *fixture) change(op backend.FlowVersionOp) backend.FlowVersions {
	f.t.Helper()
	op.Change, op.Rev = true, f.versions(op.Flow).Rev
	v, err := f.versioner().FlowVersion(f.ctx, op)
	f.no("change flow versions", err)
	return v
}

// createCurrent: Version 0 pins the run to the flow row's current version, in
// the write that makes it; a flow no worker ever served has none, and the
// start is refused, a tick's too.
func createCurrent(t *testing.T, h Harness) {
	f := newFixture(t, h)
	for _, tick := range []bool{false, true} {
		_, err := f.createOne(ref("cv", tick))
		f.is(fmt.Sprintf("a start with no version (tick %v) of a flow nobody serves", tick), err, journal.ErrUnsupported)
	}
	f.claimAs("n1", "cv", 0, backend.ServedVersion{Version: 2}, backend.ServedVersion{Version: 3})
	for _, tick := range []bool{false, true} {
		id := f.create(ref("cv", tick))[0]
		if r := f.get(id); r.Pin != 3 || r.Version != 3 {
			t.Fatalf("a start with no version (tick %v) is pinned to %d, want the current version 3", tick, r.Pin)
		}
	}
}

// createDefaults: a Version 0 run takes the queue and the priority its
// version's body declared, unless the start names its own; a Ref start of a
// version that skips when full is refused, since only a host with the body
// can judge it, and a tick of one is made.
func createDefaults(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.need(backend.CapQueue)
	f.need(backend.CapPriority)
	f.claimAs("n1", "df", 0, backend.ServedVersion{Version: 1, Queue: "slow", Priority: 4})
	if r := f.get(f.create(ref("df", false))[0]); r.Queue != "slow" || r.Priority != 4 {
		t.Fatalf("a start with no version is in queue %q with priority %d, want slow and 4", r.Queue, r.Priority)
	}
	own := ref("df", false)
	own.Queue, own.Priority = "fast", 9
	if r := f.get(f.create(own)[0]); r.Queue != "fast" || r.Priority != 9 {
		t.Fatalf("a start that names queue fast and priority 9 got %q and %d", r.Queue, r.Priority)
	}
	f.claimAs("n1", "dg", 0, backend.ServedVersion{Version: 1, SkipWhenFull: true})
	_, err := f.createOne(ref("dg", false))
	f.is("a Ref start of a version that skips when full", err, journal.ErrUnsupported)
	if _, err := f.createOne(ref("dg", true)); err != nil {
		t.Fatalf("a tick of a version that skips when full: %v, want a queued run", err)
	}
}

// createRamp: a ramp gives its share of the Version 0 runs the ramp version,
// all at 100 and none at 0, and the rest the current one.
func createRamp(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.versioner()
	f.claimAs("n1", "rp", 0, backend.ServedVersion{Version: 1}, backend.ServedVersion{Version: 2})
	const starts = 200
	for _, tc := range []struct{ pct, min, max int }{{0, 0, 0}, {100, starts, starts}, {50, starts / 4, 3 * starts / 4}} {
		f.change(backend.FlowVersionOp{Flow: "rp", Mode: "set", Current: 1, Ramp: 2, RampPct: tc.pct, By: "alice"})
		on := map[int]int{}
		for range starts {
			on[f.get(f.create(ref("rp", false))[0]).Pin]++
		}
		if on[1]+on[2] != starts || on[2] < tc.min || on[2] > tc.max {
			t.Fatalf("a ramp of %d%% to version 2 pinned %v of %d runs", tc.pct, on, starts)
		}
	}
}
