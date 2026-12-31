package backendtest

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

func init() {
	register("child/refused-start-is-a-failed-end", childRefused)
	register("child/refusal-of-a-started-child-is-ignored", childRefusedLate)
	register("child/still-stopping-wakes-the-parent-to-ask-again", childStopping)
	register("child/run-is-gone-is-a-failed-end", childGone)
	register("child/late-start-changes-nothing", childLate)
	register("child/dead-workers-attempt-is-over", childDeadWorker)
	register("child/version-is-that-of-a-new-child", childVersion)
	register("child/goes-to-the-queue-of-its-flow", childQueue)
	register("cancel/ends-a-dead-workers-run", cancelDeadWorker)
	register("versions/manual-row-keeps-its-version", manualRow)
	register("versions/defaults-are-the-latest-builds", latestDefaults)
}

// childRefused: a child with Refused makes no run, and the parent's call gets
// a failed end that says why, a definite no; a repeat adds nothing.
func childRefused(t *testing.T, h Harness) {
	f := newFixture(t, h)
	p := f.one("parent")
	c := f.claimOne("parent", p)
	f.putCall(c, "pay#0", "child", "kid")
	no := f.child(c, "pay#0", "child", "kid", func(nr *backend.NewRun) { nr.Refused = &journal.SavedError{Msg: "not today", Code: "blocked"} })
	for range 2 {
		_, err := f.createOne(no)
		f.no("a refused child", err)
	}
	f.park(c, "pay#0", "kid")
	f.status(p, journal.RunQueued) // the end came during the pass
	if _, err := f.be.Get(f.ctx, workflow.RunRef{Flow: "child", Key: "kid"}); err == nil {
		t.Errorf("a refused child is a run")
	}
	ends := f.signals(p, address(c, "pay#0").EndSignal())
	if len(ends) != 1 {
		t.Fatalf("%d ends for the call, want 1", len(ends))
	}
	var e journal.ChildEnd
	if err := json.Unmarshal(ends[0].Output, &e); err != nil || e.Status != journal.RunFailed || e.Err != "not today" || e.Code != "blocked" || !e.Definite || e.Ref.ID != "" {
		t.Fatalf("the end: %+v, %v", e, err)
	}
}

// childRefusedLate: when this very call started the child already, a refusal
// of the repeated create changes nothing.
func childRefusedLate(t *testing.T, h Harness) {
	f := newFixture(t, h)
	p := f.one("parent")
	c := f.claimOne("parent", p)
	id := f.callTo(c, "pay#0", "child", "kid", nil).ID
	cr, err := f.createOne(f.child(c, "pay#0", "child", "kid", func(nr *backend.NewRun) { nr.Refused = &journal.SavedError{Msg: "no"} }))
	if err != nil || cr.ID != id || !cr.Existing {
		t.Fatalf("a create repeated: %+v, %v; want the child %s", cr, err, id)
	}
	f.park(c, "pay#0", "kid")
	f.status(p, journal.RunWaiting)
	f.status(id, journal.RunQueued)
}

// childStopping: a child asked for again while its old attempt runs is
// Stopping; the write that ends the attempt makes the parent due, and the
// create then starts the child again.
func childStopping(t *testing.T, h Harness) {
	f := newFixture(t, h)
	fam := f.family(nil)
	kid := f.claimOne("child", fam.child)
	c := f.again(fam)
	nr := f.child(c, "pay#0", "child", "kid", nil)
	cr, err := f.createOne(nr)
	if err != nil || !cr.Stopping || cr.ID != fam.child {
		t.Fatalf("a create while the child runs: %+v, %v; want Stopping", cr, err)
	}
	f.park(c, "pay#0", "kid")
	f.settle(kid, journal.Settlement{Status: journal.RunWaiting}) // asked to cancel by the reset: it ends cancelled
	f.status(fam.child, journal.RunCancelled)
	f.status(fam.parent, journal.RunQueued)
	nr.ParentLease = f.claimOne("parent", fam.parent).Lease
	if cr, err = f.createOne(nr); err != nil || cr.Stopping {
		t.Fatalf("the create after the attempt ended: %+v, %v", cr, err)
	}
	if r := f.get(fam.child); r.Status != journal.RunQueued || r.Attempt != 2 {
		t.Fatalf("the child is %s at attempt %d, want queued at 2", r.Status, r.Attempt)
	}
}

// childGone: a call whose child's kept key names a run that was pruned gets a
// failed end that matches ErrNotFound, never a definite no, so its parent
// never waits for a run that is gone.
func childGone(t *testing.T, h Harness) {
	f := newFixture(t, h)
	k := kin{fixture: f, parent: f.one("parent")}
	k.gone()
	c := k.start()
	if !c.Pruned || !c.Unstarted || c.ID != "r_0" || c.Status != journal.RunDone {
		t.Fatalf("a create of a child that is gone: %+v; want Unstarted, Pruned, its id and kept status", c)
	}
	f.park(k.pass, "pay#0", "kid")
	f.status(k.parent, journal.RunQueued)
	if ends := k.ends(); len(ends) != 1 || ends[0].Status != journal.RunFailed || ends[0].Code != "notfound" || ends[0].Definite || ends[0].Ref.ID != "r_0" {
		t.Fatalf("the ends: %+v", ends)
	}
}

// childLate: a start is a write of the parent's pass, so one from a pass that
// lost its lease is ErrLeaseLost and makes no run, whatever became of the
// parent.
func childLate(t *testing.T, h Harness) {
	for what, moved := range map[string]func(f *fixture, p workflow.RunID, c backend.Claimed){
		"parked": func(f *fixture, _ workflow.RunID, c backend.Claimed) { f.park(c, "pay#0", "kid") },
		"claimed by another": func(f *fixture, p workflow.RunID, _ backend.Claimed) {
			f.wait(f.lease + f.lease/4)
			f.claimOne("parent", p)
		},
		"cancelled, its worker dead": func(f *fixture, p workflow.RunID, _ backend.Claimed) {
			f.wait(f.lease + f.lease/4)
			f.cancel("a run whose worker is dead", p, true, nil)
		},
	} {
		f := newExpiring(t, h)
		p := f.one("parent")
		c := f.claimOne("parent", p)
		f.putCall(c, "pay#0", "child", "kid")
		moved(f, p, c)
		_, err := f.createOne(f.child(c, "pay#0", "child", "kid", nil))
		f.is("a late start, the parent "+what, err, journal.ErrLeaseLost)
		if _, err := f.be.Get(f.ctx, workflow.RunRef{Flow: "child", Key: "kid"}); !errors.Is(err, journal.ErrNotFound) {
			t.Errorf("a late start, the parent %s, made a child: %v", what, err)
		}
	}
}

// childDeadWorker: a child whose lease ran out is not waited for: it starts
// again at once, and its old worker writes nothing any more.
func childDeadWorker(t *testing.T, h Harness) {
	f := newExpiring(t, h)
	fam := f.family(nil)
	old := f.claimOne("child", fam.child)
	f.wait(f.lease * 3 / 4)
	c := f.again(fam)
	f.wait(f.lease / 2) // the child's lease ends; the parent's goes on
	cr, err := f.callAgain(c, nil)
	if err != nil || cr.Stopping || cr.Status != journal.RunQueued {
		t.Fatalf("the call made again over a dead worker's child: %+v, %v; want it queued", cr, err)
	}
	if r := f.get(fam.child); r.Attempt != 2 {
		t.Fatalf("the child is at attempt %d, want 2", r.Attempt)
	}
	f.lost("Settle", only(f.be.Settle(f.ctx, old.Lease, journal.Settlement{Run: fam.child, Status: journal.RunDone})))
}

// childVersion: a child whose call names no version is pinned, at each start,
// as a start through a Ref is now; a flow with no current version yet gives an
// error, which starts and refuses nothing, and is asked for only where a body
// would run.
func childVersion(t *testing.T, h Harness) {
	f := newFixture(t, h)
	any := func(nr *backend.NewRun) { nr.Version = 0 }
	p := f.one("parent")
	c := f.claimOne("parent", p)
	f.putCall(c, "pay#0", "child", "kid")
	_, err := f.createOne(f.child(c, "pay#0", "child", "kid", any))
	f.is("a child of a flow with no current version", err, journal.ErrUnsupported)
	if n := len(f.records(p)); n != 1 {
		t.Fatalf("the start left %d records, want the call alone: it is no refusal", n)
	}
	f.claimAs("n1", "child", 0, backend.ServedVersion{Version: 1})
	kid, err := f.createOne(f.child(c, "pay#0", "child", "kid", any))
	f.no("start the child", err)
	f.park(c, "pay#0", "kid")
	f.done(f.claimOne("child", kid.ID))
	f.claimAs("n1", "child", 0, backend.ServedVersion{Version: 2}) // the release after it
	c = f.again(family{parent: p})
	_, err = f.callAgain(c, any)
	f.no("the call made again", err)
	if r := f.get(kid.ID); r.Pin != 2 || r.Attempt != 2 {
		t.Fatalf("started again at attempt %d on version %d, want 2 on 2", r.Attempt, r.Pin)
	}
}

// cancelDeadWorker: a run whose worker is dead ends with the cancel itself:
// no worker may ever claim its version again. Its old worker writes nothing.
func cancelDeadWorker(t *testing.T, h Harness) {
	f := newExpiring(t, h)
	id := f.one("cd")
	old := f.claimOne("cd", id)
	f.wait(f.lease + f.lease/4)
	f.cancel("a run whose worker is dead", id, true, nil)
	f.status(id, journal.RunCancelled)
	f.lost("Settle", only(f.be.Settle(f.ctx, old.Lease, journal.Settlement{Run: id, Status: journal.RunDone})))
	f.lost("Put", f.be.Put(f.ctx, id, old.Lease, rec("late#0", journal.StatusDone)))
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
		f.no("claim", err)
		got, err := f.be.(backend.FlowVersioner).FlowVersion(f.ctx, backend.FlowVersionOp{Flow: flow})
		f.no("read the setting", err)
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
		f.no("claim", err)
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

// childQueue: real flows on two workers, one that serves only the parents' queue
// and one that serves only "mail", the child flow's own. However a parent names
// the child, it goes to "mail", unless the call names another queue: else no
// worker takes it, and the parent waits for ever.
func childQueue(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.need(backend.CapQueue)
	ctx, cancel := context.WithCancel(f.ctx)
	defer cancel()
	child := workflow.Define("child", func(workflow.Ctx, int) (int, error) { return 1, nil }, workflow.Queue("mail"))
	plain, pinned := workflow.Ref[int, int]("child"), workflow.Ref[int, int]("child", workflow.Version(1))
	call := func(fl workflow.Flow[int, int], opts ...workflow.ChildOption) func(workflow.Ctx) error {
		return func(c workflow.Ctx) error {
			_, err := workflow.Call(c, "child", fl, 1, opts...)
			return err
		}
	}
	spawn := func(fl workflow.Flow[int, int], opts ...workflow.SpawnOption) func(workflow.Ctx) error {
		return func(c workflow.Ctx) error {
			g, err := workflow.Spawn(c, "child", fl, []int{1, 2}, opts...)
			if err != nil {
				return err
			}
			_, err = workflow.Wait(c, "all", g.Done())
			return err
		}
	}
	ways := []struct {
		name  string
		start func(workflow.Ctx) error
		queue string
	}{
		{"call-flow", call(child), "mail"},
		{"call-ref", call(plain), "mail"},
		{"call-ref-of-a-version", call(pinned), "mail"},
		{"call-own-queue", call(child, workflow.Queue("fast")), "fast"},
		{"call-ref-own-queue", call(plain, workflow.Queue("fast")), "fast"},
		{"spawn-flow", spawn(child), "mail"},
		{"spawn-ref", spawn(plain), "mail"},
		{"spawn-ref-of-a-version", spawn(pinned), "mail"},
		{"spawn-own-queue", spawn(child, workflow.Queue("fast")), "fast"},
	}
	eng := engine.New(f.be, engine.Poll(5*time.Millisecond))
	parents := eng.Worker(engine.Queues("parents"))
	children := eng.Worker(engine.Queues("mail", "fast"))
	f.no("register", children.Register(child))
	var refs []workflow.RunRef
	for _, way := range ways {
		parent := workflow.Define("parent-"+way.name, func(c workflow.Ctx, _ int) (int, error) { return 1, way.start(c) }, workflow.Queue("parents"))
		f.no("register", parents.Register(parent))
		hd, err := parent.Start(ctx, eng, 1)
		f.no("start", err)
		refs = append(refs, hd.Ref())
	}
	// the flow row, which a Ref asks, is there with the first claim of a worker
	f.claimAs("n0", "child", 0, backend.ServedVersion{Version: 1, Queue: "mail"})
	ended := make(chan struct{}, 2)
	for _, w := range []*engine.Worker{parents, children} {
		go func() { _ = w.Start(ctx); ended <- struct{}{} }()
	}
	defer func() { cancel(); <-ended; <-ended }()
	f.reach(journal.RunDone, refs...)
	for i, way := range ways {
		kids := f.kids(refs[i].ID)
		if len(kids) == 0 {
			t.Errorf("%s: no child", way.name)
		}
		for _, k := range kids {
			if k.Queue != way.queue {
				t.Errorf("%s: a child is on queue %q, want %q", way.name, k.Queue, way.queue)
			}
		}
	}
}

// kids are the runs a run started.
func (f *fixture) kids(parent workflow.RunID) (out []backend.RunRow) {
	f.t.Helper()
	f.need(backend.CapView)
	v, err := f.be.(backend.Viewer).View(f.ctx, parent)
	f.no("view", err)
	for _, l := range v.Children {
		out = append(out, f.get(l.Run))
	}
	return out
}
