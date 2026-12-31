package backendtest

import (
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

var versionCases = []testCase{
	{"versions/counts-live-runs", versionsCount},
	{"versions/live-lists-the-counted-runs", versionsLive},
	{"versions/done-lists-the-last-ended-first", versionsDone},
	{"versions/change-is-compare-and-set", versionsChange},
	{"versions/fleet-version-every-node-runs", versionsFleet},
	{"versions/fleet-follows-the-live-nodes", versionsFleetLive},
	{"versions/fleet-with-no-live-node-keeps-the-current", versionsFleetEmpty},
	{"versions/keeps-what-a-body-accepts", versionsAccepts},
	{"versions/manual-row-keeps-its-version", manualRow},
	{"versions/defaults-are-the-latest-builds", latestDefaults},
	{"move/pins-a-live-run", moveOne},
	{"move/matching-runs-up-to-n", moveMatching},
}

// versionsCount: Versions counts live runs per flow and pin: a done run is
// not counted, a failed one is (it can be resumed), and a due run gives the
// oldest due time.
func versionsCount(t *testing.T, h Harness) {
	f := newFixture(t, h)
	done, failed := f.createRun("vc"), f.createRun("vc")
	v2 := newRun("vc", "")
	v2.Version = 2
	f.create(v2)
	cs := f.claim("n1", 10, "vc") // the version 2 run has no body here
	if len(cs) != 2 {
		t.Fatalf("claim took %v, want the two version 1 runs", ids(cs))
	}
	for _, c := range cs {
		if c.Row.ID == done {
			f.settle(c, journal.Settlement{Status: journal.RunDone, Output: []byte(`1`)})
		} else if c.Row.ID == failed {
			f.settle(c, journal.Settlement{Status: journal.RunFailed})
		}
	}
	if c := f.versionCount("vc", 1); c.Runs != 1 {
		t.Fatalf("version 1: %+v, want 1 live run (the failed one)", c)
	}
	c := f.versionCount("vc", 2)
	if c.Runs != 1 || c.OldestDue.IsZero() || c.Served {
		t.Fatalf("version 2: %+v, want 1 due run, not served", c)
	}
}

// versionsLive: Live lists the runs of a flow and pin that Versions counts, by
// id, up to n: failed and changed ones too, never an ended one.
func versionsLive(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.need(backend.CapLive)
	var want []workflow.RunID
	for _, s := range []journal.Settlement{{Status: journal.RunFailed}, {Status: journal.RunChanged}, {Status: journal.RunWaiting}, {Status: journal.RunDone}, {Status: journal.RunCancelled}} {
		id := f.createRun("lv")
		f.settle(f.claimOne("lv", id), s)
		if !s.Status.Ended() {
			want = append(want, id)
		}
	}
	want = append(want, f.createRun("lv"))
	v2 := newRun("lv", "")
	v2.Version = 2
	f.create(v2)
	slices.Sort(want)
	live := func(n int) []workflow.RunID {
		t.Helper()
		got, err := f.be.(backend.Lister).Live(f.ctx, "lv", 1, n)
		f.noErr("live", err)
		return got
	}
	if got := live(10); !slices.Equal(got, want) {
		t.Fatalf("Live lists %v, want %v", got, want)
	}
	if got := live(2); !slices.Equal(got, want[:2]) {
		t.Fatalf("Live of 2 lists %v, want %v", got, want[:2])
	}
	if v := f.versionCount("lv", 1); v.Runs != len(want) || v.Failed != 1 || v.Changed != 1 {
		t.Fatalf("Versions counts %+v, want %d live runs, 1 of them failed and 1 changed", v, len(want))
	}
}

// versionsDone: Done lists the done runs of a flow and pin, the last ended
// first, up to n, and no other.
func versionsDone(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.need(backend.CapLive)
	var want []workflow.RunID
	for _, st := range []journal.RunStatus{journal.RunDone, journal.RunFailed, journal.RunDone, journal.RunCancelled, journal.RunDone} {
		id := f.createRun("dn")
		f.settle(f.claimOne("dn", id), journal.Settlement{Status: st})
		if st == journal.RunDone {
			want = append([]workflow.RunID{id}, want...)
		}
		f.wait(time.Second)
	}
	f.createRun("dn")
	v2 := newRun("dn", "")
	v2.Version = 2
	f.create(v2)
	for n, w := range map[int][]workflow.RunID{0: nil, 2: want[:2], 10: want} {
		got, err := f.be.(backend.Lister).Done(f.ctx, "dn", 1, n)
		f.noErr("done", err)
		if !slices.Equal(got, w) {
			t.Fatalf("Done of %d lists %v, want %v", n, got, w)
		}
	}
}

// versionsChange: a change of a flow's version row is made on the revision the
// caller read: a second change on that revision is ErrLeaseLost and writes
// nothing. Each change is logged with who made it, and no claim moves a
// version an operator set.
func versionsChange(t *testing.T, h Harness) {
	f := newFixture(t, h)
	fv := f.versioner()
	f.claimAs("n1", "vh", 0, backend.ServedVersion{Version: 1}, backend.ServedVersion{Version: 2})
	was := f.flowVersions("vh")
	set := backend.FlowVersionOp{Flow: "vh", Change: true, Rev: was.Rev, Mode: "set", Current: 1, Ramp: 2, RampPct: 10, By: "alice"}
	got, err := fv.FlowVersion(f.ctx, set)
	f.noErr("change", err)
	for _, v := range []backend.FlowVersions{got, f.flowVersions("vh")} {
		f.check("the changed row", v, fact{"mode", v.Mode == "set"}, fact{"current", v.Current == 1}, fact{"ramp", v.Ramp == 2 && v.RampPct == 10},
			fact{"revision", v.Rev != was.Rev}, fact{"log", len(v.Log) == len(was.Log)+1})
		last := v.Log[len(v.Log)-1]
		f.check("its log entry", last, fact{"by", last.By == "alice"}, fact{"current", last.Current == 1}, fact{"ramp", last.Ramp == 2 && last.RampPct == 10},
			fact{"time", !last.At.IsZero()})
	}
	set.Current, set.By = 2, "bob"
	_, err = fv.FlowVersion(f.ctx, set)
	f.wantLeaseLost("a change on an old revision", err)
	f.claimAs("n1", "vh", 0, backend.ServedVersion{Version: 1}, backend.ServedVersion{Version: 2}, backend.ServedVersion{Version: 3})
	if v := f.flowVersions("vh"); v.Current != 1 || v.Mode != "set" || v.Log[len(v.Log)-1].By != "alice" {
		t.Fatalf("after a refused change and a claim the row is %+v, want version 1 as alice set it", v)
	}
	if v := f.changeVersions(backend.FlowVersionOp{Flow: "vh", Mode: "fleet", By: "alice"}); v.Current != 3 || v.Mode != "fleet" || v.Ramp != 0 {
		t.Fatalf("back to fleet mode the row is %+v, want the highest version every live node serves, 3", v)
	}
}

// versionsFleet: in fleet mode the current version is the highest version
// every live node can run (a body of it, or one that upgrades from it), not
// the lowest of each node's top version: nodes serving {1, 3} and {1, 2}
// make 1 current, since the first runs no version 2 (design 4.9 point 7).
func versionsFleet(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.need(backend.CapFlowVersions)
	fv, ok := f.be.(backend.FlowVersioner)
	if !ok {
		t.Fatal("CapFlowVersions without FlowVersioner")
	}
	serve := func(node string, vs ...int) {
		f.claimWith("fv", func(r *backend.ClaimRequest) {
			r.Node = node
			var sv []backend.ServedVersion
			for _, v := range vs {
				sv = append(sv, backend.ServedVersion{Version: v})
			}
			r.Flows["fv"] = backend.ServedFlow{Versions: sv}
		})
	}
	current := func() int {
		r, err := fv.FlowVersion(f.ctx, backend.FlowVersionOp{Flow: "fv"})
		if err != nil {
			t.Fatalf("read flow versions: %v", err)
		}
		return r.Current
	}
	serve("n1", 1, 3)
	if c := current(); c != 3 {
		t.Fatalf("one node serving 1 and 3: current %d, want 3", c)
	}
	serve("n2", 1, 2)
	if c := current(); c != 1 {
		t.Fatalf("nodes serving {1, 3} and {1, 2}: current %d, want 1, the highest both run", c)
	}
	serve("n2", 1, 2, 3)
	if c := current(); c != 3 {
		t.Fatalf("nodes serving {1, 3} and {1, 2, 3}: current %d, want 3", c)
	}
}

// versionsFleetLive: a deploy moves the current version once the last old
// worker is gone, and a rollback lowers it; when the live nodes share no
// version it stays where it was (design 4.9 point 7).
func versionsFleetLive(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.versioner()
	at := func(when string, want int) {
		t.Helper()
		if v := f.flowVersions("fl"); v.Mode != "fleet" || v.Current != want {
			t.Fatalf("%s: mode %q, current %d; want fleet and %d", when, v.Mode, v.Current, want)
		}
	}
	f.serve("old", "fl", 0, 1)
	at("one node on version 1", 1)
	f.serve("new", "fl", 0, 2)
	at("a node on 2 beside one on 1", 1)
	f.wait(liveWithin + liveWithin/4)
	f.serve("new", "fl", 0, 2)
	at("the old node gone", 2)
	f.wait(liveWithin + liveWithin/4)
	f.serve("old", "fl", 0, 1)
	at("rolled back", 1)
	v := f.flowVersions("fl")
	if n := len(v.Log); n != 3 || v.Log[n-1].Current != 1 || v.Log[n-1].By != "fleet" || v.Log[n-1].At.IsZero() {
		t.Fatalf("the version log is %+v, want three changes by the fleet, the last to 1", v.Log)
	}
	if len(v.Nodes) != 1 || v.Nodes[0].Node != "old" || len(v.Nodes[0].Versions("fl")) != 1 {
		t.Fatalf("the live nodes are %+v, want old alone, serving version 1", v.Nodes)
	}
}

// versionsFleetEmpty: a flow turned back to fleet mode while no worker is live
// keeps its current version, so a start with no version still has one.
func versionsFleetEmpty(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.versioner()
	f.serve("n1", "fe", 0, 1, 2)
	f.wait(liveWithin + liveWithin/4)
	if v := f.changeVersions(backend.FlowVersionOp{Flow: "fe", Mode: "fleet", By: "alice"}); v.Current != 2 || len(v.Nodes) != 0 {
		t.Fatalf("fleet mode with no live node: %+v, want current 2 and no node", v)
	}
	if r := f.get(f.create(ref("fe", false))[0]); r.Pin != 2 {
		t.Fatalf("a start with no version is pinned to %d, want 2", r.Pin)
	}
}

// versionsAccepts: a flow's version row says which signals each live body
// accepts, by the node's claim and by its heartbeat. A body that says it accepts
// none is told apart from one that says nothing, a worker of an older release.
func versionsAccepts(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.versioner()
	bodies := []backend.ServedVersion{{Version: 1}, {Version: 2, Accepts: []string{}}, {Version: 3, Accepts: []string{"cancel", "paid"}}}
	said := func(when string, want []backend.ServedVersion) {
		t.Helper()
		ns := f.flowVersions("va").Nodes
		if len(ns) != 1 || !reflect.DeepEqual(ns[0].Bodies["va"], want) {
			t.Fatalf("%s the flow's nodes are %#v, want one with the bodies %#v", when, ns, want)
		}
	}
	f.claimAs("n1", "va", 0, bodies...)
	said("after a claim", bodies)
	if !backend.Has(f.be, backend.CapNodes) {
		return
	}
	bodies[1].Accepts = nil
	f.noErr("heartbeat", f.keeper().Heartbeat(f.ctx, backend.NodeInfo{Node: "n1", Bodies: map[string][]backend.ServedVersion{"va": bodies}}))
	said("after a heartbeat", bodies)
}

// manualRow: a row a claim with Manual creates has its first current version
// and no later claim moves it; Manual changes no row that exists.
func manualRow(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.need(backend.CapFlowVersions)
	claim := func(flow string, v int, manual bool) backend.FlowVersions {
		req := f.request("n1", 1)
		req.Flows[flow], req.Manual = backend.ServedFlow{Versions: []backend.ServedVersion{{Version: v}}}, manual
		_, _, err := f.be.Claim(f.ctx, req)
		f.noErr("claim", err)
		got, err := f.be.(backend.FlowVersioner).FlowVersion(f.ctx, backend.FlowVersionOp{Flow: flow})
		f.noErr("read the setting", err)
		return got
	}
	if v := claim("man", 1, true); v.Mode != "set" || v.Current != 1 {
		t.Errorf("a row made in manual mode: %+v", v)
	}
	if v := claim("man", 2, true); v.Current != 1 {
		t.Errorf("a claim moved a manual row to version %d", v.Current)
	}
	if v, err := f.be.(backend.FlowVersioner).FlowVersion(f.ctx, backend.FlowVersionOp{Flow: "read"}); err != nil || v.Mode != "fleet" {
		t.Errorf("a read of a flow with no row: %+v, %v", v, err)
	}
	if v := claim("read", 1, true); v.Mode != "set" {
		t.Errorf("a read made the row, so Manual came too late: %+v", v)
	}
	claim("auto", 1, false)
	if v := claim("auto", 2, true); v.Mode != "fleet" || v.Current != 2 {
		t.Errorf("Manual changed a row that exists: %+v", v)
	}
}

// latestDefaults: the defaults kept for a version are those of the worker
// that started last, whichever claims last.
func latestDefaults(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.need(backend.CapQueue)
	base := f.now()
	claim := func(node, queue string, since int) {
		req := f.request(node, 0)
		req.Flows["def"] = backend.ServedFlow{Versions: []backend.ServedVersion{{Version: 1, Queue: queue}}, Since: base.Add(time.Duration(since) * time.Second)}
		_, _, err := f.be.Claim(f.ctx, req)
		f.noErr("claim", err)
	}
	queue := func() string {
		nr := newRun("def", "")
		nr.Version = 0
		return f.get(f.create(nr)[0]).Queue
	}
	claim("n1", "old", 1)
	claim("n2", "new", 2)
	if q := queue(); q != "new" {
		t.Errorf("after a newer worker's claim the default queue is %q", q)
	}
	claim("n1", "old", 1)
	if q := queue(); q != "new" {
		t.Errorf("an older worker's claim brought back the queue %q", q)
	}
}

// moveOne: Move pins a run that has not ended to another version; an ended one
// is ErrRunEnded.
func moveOne(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.need(backend.CapMove)
	mv := f.be.(backend.Mover)
	id := f.createRun("mo")
	f.noErr("move", mv.Move(f.ctx, id, 2))
	if r := f.get(id); r.Pin != 2 {
		t.Fatalf("a run moved to version 2 is pinned to %d", r.Pin)
	}
	if cs := f.claim("n1", 10, "mo"); len(cs) != 0 {
		t.Fatal("a worker with version 1 alone took a run moved to 2")
	}
	cs := f.claimAs("n1", "mo", 10, backend.ServedVersion{Version: 2})
	if len(cs) != 1 || cs[0].Row.ID != id {
		t.Fatalf("a worker with version 2 took %v, want the moved run", ids(cs))
	}
	f.done(cs[0])
	f.wantErr("move of a done run", mv.Move(f.ctx, id, 3), journal.ErrRunEnded)
	f.wantErr("move of an unknown run", mv.Move(f.ctx, "r_missing", 3), journal.ErrNotFound)
}

// moveMatching: MoveMatching moves up to n runs of one flow and pin that have
// not ended, with NoRecords only those that saved nothing, and says how many.
func moveMatching(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.need(backend.CapMoveMatching)
	bm := f.be.(backend.BulkMover)
	saved := f.createRun("mm")
	c := f.claimOne("mm", saved)
	f.noErr("put", f.be.Put(f.ctx, saved, c.Lease, rec("a#0", journal.StatusDone)))
	f.settle(c, journal.Settlement{Status: journal.RunWaiting})
	ended := f.createRun("mm")
	f.done(f.claimOne("mm", ended))
	other := newRun("mm", "")
	other.Version = 5
	f.create(other)
	for range 3 {
		f.createRun("mm")
	}
	move := func(flt backend.MoveFilter, n, want int) {
		t.Helper()
		flt.Flow, flt.Pin = "mm", 1
		if got, err := bm.MoveMatching(f.ctx, flt, 2, n); err != nil || got != want {
			t.Fatalf("MoveMatching(%+v, n %d) moved %d runs, %v; want %d", flt, n, got, err, want)
		}
	}
	move(backend.MoveFilter{NoRecords: true}, 2, 2)
	move(backend.MoveFilter{NoRecords: true}, 10, 1)
	if v := f.versionCount("mm", 2); v.Runs != 3 {
		t.Fatalf("version 2 has %d runs, want the 3 that saved nothing", v.Runs)
	}
	move(backend.MoveFilter{}, 10, 1)
	for id, pin := range map[workflow.RunID]int{saved: 2, ended: 1, other.ID: 5} {
		if r := f.get(id); r.Pin != pin {
			t.Fatalf("a %s run is pinned to %d, want %d", r.Status, r.Pin, pin)
		}
	}
}
