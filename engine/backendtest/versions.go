package backendtest

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

func init() {
	register("versions/counts-live-runs", versionsCount)
	register("get/by-flow-and-key", getByKey)
	register("limits/continue-keeps-slots", limitsContinue)
}

// versionsCount: Versions counts live runs per flow and pin: a done run is
// not counted, a failed one is (it can be resumed), and a due run gives the
// oldest due time.
func versionsCount(t *testing.T, h Harness) {
	f := newFixture(t, h)
	done, failed := f.one("vc"), f.one("vc")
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
	if c := f.version("vc", 1); c.Runs != 1 {
		t.Fatalf("version 1: %+v, want 1 live run (the failed one)", c)
	}
	c := f.version("vc", 2)
	if c.Runs != 1 || c.OldestDue.IsZero() || c.Served {
		t.Fatalf("version 2: %+v, want 1 due run, not served", c)
	}
}

// getByKey: Get finds a keyed run by its flow and key, and the same key on
// another flow names nothing.
func getByKey(t *testing.T, h Harness) {
	f := newFixture(t, h)
	id := f.create(newRun("gk", "order-7"))[0]
	r, err := f.be.Get(f.ctx, workflow.RunRef{Flow: "gk", Key: "order-7"})
	if err != nil || r.ID != id || r.Key != "order-7" || r.Flow != "gk" {
		t.Fatalf("get by flow and key: %+v, %v; want run %s", r, err, id)
	}
	if _, err := f.be.Get(f.ctx, workflow.RunRef{Flow: "other", Key: "order-7"}); !errors.Is(err, journal.ErrNotFound) {
		t.Fatalf("get of the key on another flow: %v, want ErrNotFound", err)
	}
}

// limitsContinue: a run that continues as new keeps its limit slots into
// the next generation: another run of the key is refused meanwhile, and the
// next generation is admitted.
func limitsContinue(t *testing.T, h Harness) {
	f := newFixture(t, h)
	lim := f.limiter()
	key := journal.LimitKey{Key: "feed:1", Max: 1}
	nr := newRun("ct", "")
	nr.Limits = []journal.LimitKey{key}
	a := f.create(nr)[0]
	ca := f.claimOne("ct", a)
	if !f.admit(ca, nil, key) {
		t.Fatal("the first run of an empty key was refused")
	}
	f.settle(ca, journal.Settlement{Status: journal.RunQueued, Continue: &journal.Continue{Input: []byte(`{}`), Codec: journal.JSONCodec,
		Instance: journal.NewInstanceID(), Target: 1}})
	if n, _, err := lim.Holding(f.ctx, key.Key); err != nil || n != 1 {
		t.Fatalf("after the continue: Holding %d, %v; want 1", n, err)
	}
	nb := newRun("ct", "")
	nb.Limits = []journal.LimitKey{key}
	b := f.create(nb)[0]
	cs := f.claim("n1", 10, "ct")
	byID := map[workflow.RunID]backend.Claimed{}
	for _, c := range cs {
		byID[c.Row.ID] = c
	}
	cb, okB := byID[b]
	ca2, okA := byID[a]
	if !okA || !okB {
		t.Fatalf("claim took %v, want both runs", ids(cs))
	}
	if f.admit(cb, nil, key) { // first, so a slot given back at the continue is free for it
		t.Fatal("another run of the key was admitted while the continued run held its slot")
	}
	if !f.admit(ca2, nil, key) {
		t.Fatal("the next generation was refused its own slot")
	}
}

func init() {
	register("versions/change-is-compare-and-set", versionsChange)
	register("versions/fleet-with-no-live-node-keeps-the-current", versionsFleetEmpty)
	register("versions/live-lists-the-counted-runs", versionsLive)
	register("versions/done-lists-the-last-ended-first", versionsDone)
	register("move/pins-a-live-run", moveOne)
	register("move/matching-runs-up-to-n", moveMatching)
}

// versionsChange: a change of a flow's version row is made on the revision the
// caller read: a second change on that revision is ErrLeaseLost and writes
// nothing. Each change is logged with who made it, and no claim moves a
// version an operator set.
func versionsChange(t *testing.T, h Harness) {
	f := newFixture(t, h)
	fv := f.versioner()
	f.claimAs("n1", "vh", 0, backend.ServedVersion{Version: 1}, backend.ServedVersion{Version: 2})
	was := f.versions("vh")
	set := backend.FlowVersionOp{Flow: "vh", Change: true, Rev: was.Rev, Mode: "set", Current: 1, Ramp: 2, RampPct: 10, By: "alice"}
	got, err := fv.FlowVersion(f.ctx, set)
	f.no("change", err)
	for _, v := range []backend.FlowVersions{got, f.versions("vh")} {
		f.all("the changed row", v, check{"mode", v.Mode == "set"}, check{"current", v.Current == 1}, check{"ramp", v.Ramp == 2 && v.RampPct == 10},
			check{"revision", v.Rev != was.Rev}, check{"log", len(v.Log) == len(was.Log)+1})
		last := v.Log[len(v.Log)-1]
		f.all("its log entry", last, check{"by", last.By == "alice"}, check{"current", last.Current == 1}, check{"ramp", last.Ramp == 2 && last.RampPct == 10},
			check{"time", !last.At.IsZero()})
	}
	set.Current, set.By = 2, "bob"
	_, err = fv.FlowVersion(f.ctx, set)
	f.lost("a change on an old revision", err)
	f.claimAs("n1", "vh", 0, backend.ServedVersion{Version: 1}, backend.ServedVersion{Version: 2}, backend.ServedVersion{Version: 3})
	if v := f.versions("vh"); v.Current != 1 || v.Mode != "set" || v.Log[len(v.Log)-1].By != "alice" {
		t.Fatalf("after a refused change and a claim the row is %+v, want version 1 as alice set it", v)
	}
	if v := f.change(backend.FlowVersionOp{Flow: "vh", Mode: "fleet", By: "alice"}); v.Current != 3 || v.Mode != "fleet" || v.Ramp != 0 {
		t.Fatalf("back to fleet mode the row is %+v, want the highest version every live node serves, 3", v)
	}
}

// versionsFleetEmpty: a flow turned back to fleet mode while no worker is live
// keeps its current version, so a start with no version still has one.
func versionsFleetEmpty(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.versioner()
	f.serve("n1", "fe", 0, 1, 2)
	f.wait(liveWithin + liveWithin/4)
	if v := f.change(backend.FlowVersionOp{Flow: "fe", Mode: "fleet", By: "alice"}); v.Current != 2 || len(v.Nodes) != 0 {
		t.Fatalf("fleet mode with no live node: %+v, want current 2 and no node", v)
	}
	if r := f.get(f.create(ref("fe", false))[0]); r.Pin != 2 {
		t.Fatalf("a start with no version is pinned to %d, want 2", r.Pin)
	}
}

// versionsLive: Live lists the runs of a flow and pin that Versions counts, by
// id, up to n: failed and changed ones too, never an ended one.
func versionsLive(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.need(backend.CapLive)
	var want []workflow.RunID
	for _, s := range []journal.Settlement{{Status: journal.RunFailed}, {Status: journal.RunChanged}, {Status: journal.RunWaiting}, {Status: journal.RunDone}, {Status: journal.RunCancelled}} {
		id := f.one("lv")
		f.settle(f.claimOne("lv", id), s)
		if !s.Status.Ended() {
			want = append(want, id)
		}
	}
	want = append(want, f.one("lv"))
	v2 := newRun("lv", "")
	v2.Version = 2
	f.create(v2)
	slices.Sort(want)
	live := func(n int) []workflow.RunID {
		t.Helper()
		got, err := f.be.(backend.Lister).Live(f.ctx, "lv", 1, n)
		f.no("live", err)
		return got
	}
	if got := live(10); !slices.Equal(got, want) {
		t.Fatalf("Live lists %v, want %v", got, want)
	}
	if got := live(2); !slices.Equal(got, want[:2]) {
		t.Fatalf("Live of 2 lists %v, want %v", got, want[:2])
	}
	if v := f.version("lv", 1); v.Runs != len(want) || v.Failed != 1 || v.Changed != 1 {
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
		id := f.one("dn")
		f.settle(f.claimOne("dn", id), journal.Settlement{Status: st})
		if st == journal.RunDone {
			want = append([]workflow.RunID{id}, want...)
		}
		f.wait(time.Second)
	}
	f.one("dn")
	v2 := newRun("dn", "")
	v2.Version = 2
	f.create(v2)
	for n, w := range map[int][]workflow.RunID{0: nil, 2: want[:2], 10: want} {
		got, err := f.be.(backend.Lister).Done(f.ctx, "dn", 1, n)
		f.no("done", err)
		if !slices.Equal(got, w) {
			t.Fatalf("Done of %d lists %v, want %v", n, got, w)
		}
	}
}

// moveOne: Move pins a run that has not ended to another version; an ended one
// is ErrRunEnded.
func moveOne(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.need(backend.CapMove)
	mv := f.be.(backend.Mover)
	id := f.one("mo")
	f.no("move", mv.Move(f.ctx, id, 2))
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
	f.is("move of a done run", mv.Move(f.ctx, id, 3), journal.ErrRunEnded)
	f.is("move of an unknown run", mv.Move(f.ctx, "r_missing", 3), journal.ErrNotFound)
}

// moveMatching: MoveMatching moves up to n runs of one flow and pin that have
// not ended, with NoRecords only those that saved nothing, and says how many.
func moveMatching(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.need(backend.CapMoveMatching)
	bm := f.be.(backend.BulkMover)
	saved := f.one("mm")
	c := f.claimOne("mm", saved)
	f.no("put", f.be.Put(f.ctx, saved, c.Lease, rec("a#0", journal.StatusDone)))
	f.settle(c, journal.Settlement{Status: journal.RunWaiting})
	ended := f.one("mm")
	f.done(f.claimOne("mm", ended))
	other := newRun("mm", "")
	other.Version = 5
	f.create(other)
	for range 3 {
		f.one("mm")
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
	if v := f.version("mm", 2); v.Runs != 3 {
		t.Fatalf("version 2 has %d runs, want the 3 that saved nothing", v.Runs)
	}
	move(backend.MoveFilter{}, 10, 1)
	for id, pin := range map[workflow.RunID]int{saved: 2, ended: 1, other.ID: 5} {
		if r := f.get(id); r.Pin != pin {
			t.Fatalf("a %s run is pinned to %d, want %d", r.Status, r.Pin, pin)
		}
	}
}
