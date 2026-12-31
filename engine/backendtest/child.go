package backendtest

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/history"
	"github.com/ubgo/workflow/journal"
)

var childCases = []testCase{
	{"child/end-wakes-its-parent", childEnd},
	{"child/cancelled-with-its-parent", childCascade},
	{"child/end-to-an-old-attempt-is-history", childOldEnd},
	{"child/refused-start-is-a-failed-end", childRefused},
	{"child/refusal-of-a-started-child-is-ignored", childRefusedLate},
	{"child/still-stopping-wakes-the-parent-to-ask-again", childStopping},
	{"child/run-is-gone-is-a-failed-end", childGone},
	{"child/late-start-changes-nothing", childLate},
	{"child/dead-workers-attempt-is-over", childDeadWorker},
	{"child/version-is-that-of-a-new-child", childVersion},
	{"child/goes-to-the-queue-of-its-flow", childQueue},
	{"child/call-gives-up-at-its-timeout", callTimeout},
	{"child/lost-signals-fail-the-call", childLostSignals},
}

// childEnd: each way a child ends reaches its parent's call in the write that
// ends it, once, and makes the parked parent due.
func childEnd(t *testing.T, h Harness) {
	for _, s := range []journal.Settlement{
		{Status: journal.RunDone, Output: []byte(`7`), Codec: "json"},
		{Status: journal.RunFailed, Err: &journal.SavedError{Msg: "no"}},
		{Status: journal.RunCancelled},
	} {
		f := newFixture(t, h)
		fam := f.family(nil)
		f.wantStatus(fam.parent, journal.RunWaiting)
		f.settle(f.claimOne("child", fam.child), s)
		f.wantStatus(fam.parent, journal.RunQueued)
		ends := f.signals(fam.parent, address(fam.pass, "pay#0").EndSignal())
		if len(ends) != 1 {
			t.Fatalf("a %s child sent %d ends, want 1", s.Status, len(ends))
		}
		var e journal.ChildEnd
		f.noErr("decode the end", json.Unmarshal(ends[0].Output, &e))
		if e.Status != s.Status || e.Ref.ID != fam.child || string(e.Out) != string(s.Output) || s.Err != nil && e.Err != s.Err.Msg {
			t.Fatalf("a %s child's end says %+v", s.Status, e)
		}
	}
}

// childCascade: when a parent ends, done or cancelled, each child still live
// is cancelled in the same write, a running one by a request; a detached child
// goes on.
func childCascade(t *testing.T, h Harness) {
	for _, end := range []workflow.RunStatus{journal.RunCancelled, journal.RunDone} {
		f := newFixture(t, h)
		p := f.createRun("parent")
		pc := f.claimOne("parent", p)
		running := f.callTo(pc, "a#0", "child", "ka", nil).ID
		f.claimOne("child", running)
		queued := f.callTo(pc, "b#0", "child", "kb", nil).ID
		detached := f.callTo(pc, "c#0", "child", "kc", func(nr *backend.NewRun) { nr.Parent.Detached = true }).ID
		if end == journal.RunDone {
			f.done(pc)
		} else {
			f.park(pc, "a#0", "ka")
			f.cancel("a waiting parent", p, true, nil)
		}
		f.wantStatus(p, end)
		f.wantStatus(queued, journal.RunCancelled)
		if r := f.get(running); r.Status != journal.RunRunning || !r.CancelAsked {
			t.Fatalf("the running child of a %s parent is %s, asked to cancel %v; want running, asked", end, r.Status, r.CancelAsked)
		}
		if r := f.get(detached); r.Status != journal.RunQueued || r.CancelAsked {
			t.Fatalf("the detached child of a %s parent is %s, asked to cancel %v; want queued, not asked", end, r.Status, r.CancelAsked)
		}
	}
}

// childOldEnd: a child that ends after its parent was reset ends into the old
// attempt's history: the parent's new attempt neither reads it nor wakes.
func childOldEnd(t *testing.T, h Harness) {
	f := newFixture(t, h)
	fam := f.family(nil)
	kid := f.claimOne("child", fam.child)
	f.reset(fam.parent, journal.ResetRequest{From: "pay#0"})
	pc := f.claimOne("parent", fam.parent)
	f.settle(pc, journal.Settlement{Status: journal.RunWaiting, Waits: []journal.Waiting{{Kind: journal.KindWait, Key: "ok#0", Signal: "ok"}}})
	f.settle(kid, journal.Settlement{Status: journal.RunCancelled})
	f.wantStatus(fam.parent, journal.RunWaiting)
	if recs := f.records(fam.parent); len(recs) != 0 {
		t.Fatalf("the new attempt reads the old one's child end: %+v", recs)
	}
	f.wantOldEnd(fam.pass, "pay#0")
}

// childRefused: a start that says Refused makes no run. The call of the parent
// gets a failed end that says why, and that the child surely did nothing (a
// definite no). A repeat of the start adds nothing.
func childRefused(t *testing.T, h Harness) {
	f := newFixture(t, h)
	p := f.createRun("parent")
	c := f.claimOne("parent", p)
	f.putCall(c, "pay#0", "child", "kid")
	no := f.child(c, "pay#0", "child", "kid", func(nr *backend.NewRun) { nr.Refused = &journal.SavedError{Msg: "not today", Code: "blocked"} })
	for range 2 {
		_, err := f.tryCreate(no)
		f.noErr("a refused child", err)
	}
	f.park(c, "pay#0", "kid")
	f.wantStatus(p, journal.RunQueued) // the end came during the pass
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
	p := f.createRun("parent")
	c := f.claimOne("parent", p)
	id := f.callTo(c, "pay#0", "child", "kid", nil).ID
	cr, err := f.tryCreate(f.child(c, "pay#0", "child", "kid", func(nr *backend.NewRun) { nr.Refused = &journal.SavedError{Msg: "no"} }))
	if err != nil || cr.ID != id || !cr.Existing {
		t.Fatalf("a create repeated: %+v, %v; want the child %s", cr, err, id)
	}
	f.park(c, "pay#0", "kid")
	f.wantStatus(p, journal.RunWaiting)
	f.wantStatus(id, journal.RunQueued)
}

// childStopping: a child is asked for again while its old attempt runs. Create
// answers Stopping and starts nothing. The write that ends the old attempt makes
// the parent due, and the create it then makes starts the child again.
func childStopping(t *testing.T, h Harness) {
	f := newFixture(t, h)
	fam := f.family(nil)
	kid := f.claimOne("child", fam.child)
	c := f.resetToCall(fam)
	nr := f.child(c, "pay#0", "child", "kid", nil)
	cr, err := f.tryCreate(nr)
	if err != nil || !cr.Stopping || cr.ID != fam.child {
		t.Fatalf("a create while the child runs: %+v, %v; want Stopping", cr, err)
	}
	f.park(c, "pay#0", "kid")
	f.settle(kid, journal.Settlement{Status: journal.RunWaiting}) // asked to cancel by the reset: it ends cancelled
	f.wantStatus(fam.child, journal.RunCancelled)
	f.wantStatus(fam.parent, journal.RunQueued)
	nr.ParentLease = f.claimOne("parent", fam.parent).Lease
	if cr, err = f.tryCreate(nr); err != nil || cr.Stopping {
		t.Fatalf("the create after the attempt ended: %+v, %v", cr, err)
	}
	if r := f.get(fam.child); r.Status != journal.RunQueued || r.Attempt != 2 {
		t.Fatalf("the child is %s at attempt %d, want queued at 2", r.Status, r.Attempt)
	}
}

// childGone: a call names a child by a kept key whose run was pruned. It gets a
// failed end that matches ErrNotFound, so the parent does not wait for a run
// that is gone. The end is no definite no, since nobody knows what the run did.
func childGone(t *testing.T, h Harness) {
	f := newFixture(t, h)
	k := kin{fixture: f, parent: f.createRun("parent")}
	k.gone()
	c := k.start()
	if !c.Pruned || !c.Unstarted || c.ID != "r_0" || c.Status != journal.RunDone {
		t.Fatalf("a create of a child that is gone: %+v; want Unstarted, Pruned, its id and kept status", c)
	}
	f.park(k.pass, "pay#0", "kid")
	f.wantStatus(k.parent, journal.RunQueued)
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
		f := newFixture(t, h)
		p := f.createRun("parent")
		c := f.claimOne("parent", p)
		f.putCall(c, "pay#0", "child", "kid")
		moved(f, p, c)
		_, err := f.tryCreate(f.child(c, "pay#0", "child", "kid", nil))
		f.wantErr("a late start, the parent "+what, err, journal.ErrLeaseLost)
		if _, err := f.be.Get(f.ctx, workflow.RunRef{Flow: "child", Key: "kid"}); !errors.Is(err, journal.ErrNotFound) {
			t.Errorf("a late start, the parent %s, made a child: %v", what, err)
		}
	}
}

// childDeadWorker: a child whose lease ran out is not waited for: it starts
// again at once, and its old worker can write nothing more.
func childDeadWorker(t *testing.T, h Harness) {
	f := newFixture(t, h)
	fam := f.family(nil)
	old := f.claimOne("child", fam.child)
	f.wait(f.lease * 3 / 4)
	c := f.resetToCall(fam)
	f.wait(f.lease / 2) // the child's lease ends; the parent's goes on
	cr, err := f.callAgain(c, nil)
	if err != nil || cr.Stopping || cr.Status != journal.RunQueued {
		t.Fatalf("the call made again over a dead worker's child: %+v, %v; want it queued", cr, err)
	}
	if r := f.get(fam.child); r.Attempt != 2 {
		t.Fatalf("the child is at attempt %d, want 2", r.Attempt)
	}
	f.wantLeaseLost("Settle", errOf(f.be.Settle(f.ctx, old.Lease, journal.Settlement{Run: fam.child, Status: journal.RunDone})))
}

// childVersion: a child whose call names no version is pinned, at each start, to
// the version that is current then. When the flow has no current version yet the
// create fails, and nothing is started or refused. A start that runs no body
// needs no version.
func childVersion(t *testing.T, h Harness) {
	f := newFixture(t, h)
	any := func(nr *backend.NewRun) { nr.Version = 0 }
	p := f.createRun("parent")
	c := f.claimOne("parent", p)
	f.putCall(c, "pay#0", "child", "kid")
	_, err := f.tryCreate(f.child(c, "pay#0", "child", "kid", any))
	f.wantErr("a child of a flow with no current version", err, journal.ErrUnsupported)
	if n := len(f.records(p)); n != 1 {
		t.Fatalf("the start left %d records, want the call alone: it is no refusal", n)
	}
	f.claimAs("n1", "child", 0, backend.ServedVersion{Version: 1})
	kid, err := f.tryCreate(f.child(c, "pay#0", "child", "kid", any))
	f.noErr("start the child", err)
	f.park(c, "pay#0", "kid")
	f.done(f.claimOne("child", kid.ID))
	f.claimAs("n1", "child", 0, backend.ServedVersion{Version: 2}) // the release after it
	c = f.resetToCall(family{parent: p})
	_, err = f.callAgain(c, any)
	f.noErr("the call made again", err)
	if r := f.get(kid.ID); r.Pin != 2 || r.Attempt != 2 {
		t.Fatalf("started again at attempt %d on version %d, want 2 on 2", r.Attempt, r.Pin)
	}
	p = f.createRun("refuser")
	c = f.claimOne("refuser", p)
	f.putCall(c, "pay#0", "unserved", "kid")
	cr, err := f.tryCreate(f.child(c, "pay#0", "unserved", "kid", func(nr *backend.NewRun) {
		nr.Version, nr.Refused = 0, &journal.SavedError{Msg: "not today"}
	}))
	f.noErr("a refused child of a flow with no current version", err)
	if !cr.Unstarted {
		t.Errorf("a refused child of a flow with no current version: %+v, want it unstarted", cr)
	}
	ends := f.signals(p, address(c, "pay#0").EndSignal())
	var e journal.ChildEnd
	if len(ends) != 1 || json.Unmarshal(ends[0].Output, &e) != nil || e.Status != journal.RunFailed || !e.Definite {
		t.Errorf("the ends of the refused child: %+v, want one, failed and a definite no", ends)
	}
}

// childQueue: real flows on two workers, one that serves only the queue of the
// parents and one that serves "mail", the queue of the child flow, and "fast". However
// the parent names the child, it goes to "mail", unless the call names another
// queue, here "fast". In any other queue no worker takes it, and the parent waits for
// ever.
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
	eng := engine.New(f.be, engine.Poll(5*time.Millisecond), engine.Observe(f.observe))
	parents := eng.Worker(engine.Queues("parents"))
	children := eng.Worker(engine.Queues("mail", "fast"))
	f.noErr("register", children.Register(child))
	var refs []workflow.RunRef
	for _, way := range ways {
		parent := workflow.Define("parent-"+way.name, func(c workflow.Ctx, _ int) (int, error) { return 1, way.start(c) }, workflow.Queue("parents"))
		f.noErr("register", parents.Register(parent))
		hd, err := parent.Start(ctx, eng, 1)
		f.noErr("start", err)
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
		kids := f.children(refs[i].ID)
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

// callTimeout runs real flows on an engine: a parent calls, for a day at most, a
// child that waits for a signal nobody sends. Both wait until a second before the
// day is over. At its end the parent is due, its Call says ErrTimeout, and the
// child is cancelled at once: the parent goes on, so it is not its end that
// stops the child.
func callTimeout(t *testing.T, h Harness) {
	const day = 24 * time.Hour
	f := newFixture(t, h)
	f.need(backend.CapView) // the child is found in the parent's history
	goOn, never := workflow.NewSignal[string]("go-on"), workflow.NewSignal[string]("never")
	child := workflow.Define("ct-child", func(c workflow.Ctx, _ string) (string, error) {
		return workflow.Wait(c, "never", never)
	}, workflow.Accepts(never))
	parent := workflow.Define("ct-parent", func(c workflow.Ctx, in string) (string, error) {
		_, err := workflow.Call(c, "child", child, in, workflow.Timeout(day))
		if !errors.Is(err, workflow.ErrTimeout) {
			return "", err
		}
		return workflow.Wait(c, "go-on", goOn)
	}, workflow.Accepts(goOn))
	ctx, cancel := context.WithTimeout(f.ctx, time.Minute)
	defer cancel()
	eng := engine.New(f.be, engine.Clock(f.clk), engine.Logger(nil))
	w := eng.Worker()
	f.noErr("register", w.Register(child, parent))
	ended := make(chan struct{})
	go func() { defer close(ended); _ = w.Start(ctx) }()
	defer func() { cancel(); <-ended }()
	hd, err := parent.Start(ctx, eng, "x")
	f.noErr("start", err)
	f.noErr("idle", eng.Idle(ctx))
	v, err := history.Read(ctx, eng.Backend(), hd.Ref())
	f.noErr("read the parent", err)
	if len(v.Children) != 1 {
		t.Fatalf("the call started %+v, want one child", v.Children)
	}
	kid := v.Children[0].Run
	f.wait(day - time.Second)
	f.noErr("idle", eng.Idle(ctx))
	f.wantStatus(hd.Ref().ID, workflow.StatusWaiting)
	f.wantStatus(kid, workflow.StatusWaiting)
	f.wait(time.Second)
	f.noErr("idle", eng.Idle(ctx))
	f.wantStatus(kid, workflow.StatusCancelled)
	info, err := hd.Info(ctx)
	f.noErr("info", err)
	if info.Status != workflow.StatusWaiting || info.WaitingFor != "signal go-on" {
		t.Fatalf("the parent is %s for %q, want it told, and waiting for go-on", info.Status, info.WaitingFor)
	}
	f.noErr("send", workflow.Send(ctx, eng, hd.Ref(), goOn, "gave up"))
	if out, err := hd.Result(ctx); err != nil || out != "gave up" {
		t.Fatalf("the parent ended with %q, %v", out, err)
	}
}

// childLostSignals: a generation of the child took signals and was pruned, so
// the child cannot start again as it ran. Its call fails for good and names the
// generation, and the child stays as it was. With DropSignals the signals it
// took are not needed, and it starts.
func childLostSignals(t *testing.T, h Harness) {
	for _, drop := range []bool{false, true} {
		f := newFixture(t, h)
		f.pruner()
		fam := f.family(nil)
		f.noErr("deliver", errOf(f.be.Deliver(f.ctx, fam.child, journal.Record{ID: "ev", Output: []byte(`1`)})))
		kid := f.claimOne("child", fam.child)
		took := rec("ev#0", journal.StatusDone)
		took.Kind, took.ID, took.Took = journal.KindWait, "ev", f.signals(fam.child, "ev")[0].Key
		f.noErr("put", f.be.Put(f.ctx, fam.child, kid.Lease, took))
		f.continueAsNew(kid)
		f.wait(time.Second)
		f.prune(10)
		f.done(f.claimOne("child", fam.child))
		c := f.resetToCall(fam)
		cr, err := f.callAgain(c, func(nr *backend.NewRun) { nr.DropSignals = drop })
		f.noErr("the call made again", err)
		r := f.get(fam.child)
		if drop {
			if cr.Unstarted || r.Attempt != 2 || r.Generation != 1 {
				t.Fatalf("with DropSignals: %+v, the child at attempt %d, generation %d; want it started again", cr, r.Attempt, r.Generation)
			}
			continue
		}
		if !cr.Unstarted || r.Attempt != 1 || r.Status != journal.RunDone {
			t.Fatalf("%+v, the child %s at attempt %d; want no start and the child as it was", cr, r.Status, r.Attempt)
		}
		if _, err := f.callAgain(c, func(nr *backend.NewRun) { nr.DropSignals = true }); err != nil || f.get(fam.child).Attempt != 1 {
			t.Fatalf("the call was answered, and asked again it started the child after all (%v)", err)
		}
		if e := f.endOf(fam, c); e.Code != "notfound" || e.Definite || !strings.Contains(e.Err, "generation 1 ") {
			t.Fatalf("the call ended %+v, want notfound, not a definite no, and the name of generation 1", e)
		}
	}
}
