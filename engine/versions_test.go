package engine_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/history"
	"github.com/ubgo/workflow/engine/versions"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/workflowtest"
)

var verOK = workflow.NewSignal[string]("ok")

// verFlow is version v of the flow "ver": one call, then a wait.
func verFlow(v int) workflow.Flow[in, out] {
	return workflow.Define("ver", func(ctx workflow.Ctx, x in) (out, error) {
		if _, err := workflow.Run(ctx, "load", func(context.Context) (out, error) { return out{N: v}, nil }); err != nil {
			return out{}, err
		}
		_, err := workflow.Wait(ctx, "ok", verOK)
		return out{N: v}, err
	}, workflow.Version(v), workflow.Accepts(verOK))
}

func (r *rig) pinOf(ref workflow.RunRef) int {
	r.t.Helper()
	row, err := r.eng.Get(r.ctx, ref)
	if err != nil {
		r.t.Fatal(err)
	}
	return row.Pin
}

// count is the live runs of "ver" pinned to pin.
func count(r *rig, eng *engine.Engine, pin int) backend.VersionCount {
	r.t.Helper()
	vs, err := eng.Versions(r.ctx)
	if err != nil {
		r.t.Fatal(err)
	}
	for _, v := range vs {
		if v.Flow == "ver" && v.Pin == pin {
			return v
		}
	}
	return backend.VersionCount{}
}

// The version tools on one story: v1 runs wait when the only live worker
// left has v2.
// strandedV1 starts three v1 runs and one v2 run on a node that serves both,
// stops it, and starts a new engine that serves v2 only: the v1 runs are
// stranded there. It returns that engine, the v1 runs and the stop of the
// new worker.
func strandedV1(t *testing.T, r *rig) (*engine.Engine, []workflow.RunRef, func()) {
	t.Helper()
	v1, v2 := verFlow(1), verFlow(2)
	wa := r.eng.Worker()
	if err := wa.Register(v1, v2); err != nil {
		t.Fatal(err)
	}
	stopA := r.stoppable(wa)
	var olds []workflow.RunRef
	for _, id := range []string{"a", "b", "c"} {
		h, err := v1.Start(r.ctx, r.eng, in{ID: id})
		if err != nil {
			t.Fatal(err)
		}
		olds = append(olds, h.Ref())
	}
	if _, err := v2.Start(r.ctx, r.eng, in{ID: "d"}); err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	if c := count(r, r.eng, 1); c.Runs != 3 || !c.Served {
		t.Fatalf("v1 count %+v, want 3 served", c)
	}
	if c := count(r, r.eng, 2); c.Runs != 1 {
		t.Fatalf("v2 count %+v", c)
	}
	stopA()
	r.fk.Advance(5 * time.Minute) // A's node is no longer live

	// a new engine with only v2: the v1 runs are stranded
	eng2 := r.engine()
	strict := eng2.Worker(engine.StrictStrand())
	if err := strict.Register(v2); err != nil {
		t.Fatal(err)
	}
	if err := strict.Start(r.ctx); !errors.Is(err, engine.ErrWouldStrand) {
		t.Fatalf("StrictStrand start: %v, want ErrWouldStrand", err)
	}
	w2 := eng2.Worker()
	if err := w2.Register(v2); err != nil {
		t.Fatal(err)
	}
	stop2 := r.stoppable(w2)
	r.eventually("the stranded warning", func() bool { return strings.Contains(r.log.String(), "stranded runs") })
	if c := count(r, eng2, 1); c.Runs != 3 || c.Served {
		t.Fatalf("v1 count on the new engine %+v, want 3 unserved", c)
	}
	if _, err := v1.Start(r.ctx, eng2, in{ID: "e"}); !errors.Is(err, engine.ErrWouldStrand) {
		t.Fatalf("typed start of an unserved older version: %v, want ErrWouldStrand", err)
	}
	return eng2, olds, stop2
}

// Move takes a waiting run to another version only when this engine or a live node
// serves it, back too; MoveMatching takes the rest; and every moved run ends.
func TestVersionTools(t *testing.T) {
	r := newFakeRig(t)
	v1 := verFlow(1)
	eng2, olds, stop2 := strandedV1(t, r)
	defer stop2()

	// Move: no body and no live node of v1 or v7 is refused; v2 is served here
	if err := eng2.Move(r.ctx, olds[0], 7); !errors.Is(err, workflow.ErrMisuse) {
		t.Fatalf("move to v7: %v", err)
	}
	if err := eng2.Move(r.ctx, olds[0], 2); err != nil {
		t.Fatal(err)
	}
	if err := eng2.Move(r.ctx, olds[0], 1); !errors.Is(err, workflow.ErrMisuse) {
		t.Fatalf("move back to v1 with no live v1 node: %v", err)
	}
	// a live node that serves v1 (another process) makes the move back legal
	eng3 := r.engine()
	w3 := eng3.Worker()
	if err := w3.Register(v1); err != nil {
		t.Fatal(err)
	}
	stop3 := r.stoppable(w3)
	r.idle(eng3)
	if err := eng2.Move(r.ctx, olds[0], 1); err != nil {
		t.Fatalf("move back with a live v1 node: %v", err)
	}
	stop3()
	if p := r.pinOf(olds[0]); p != 1 {
		t.Fatalf("pin %d after the move back", p)
	}
	if n, err := eng2.MoveMatching(r.ctx, backend.MoveFilter{Flow: "ver", Pin: 2}, 2, 10); n != 0 || !errors.Is(err, workflow.ErrMisuse) {
		t.Fatalf("MoveMatching to the version the runs are on: %d, %v; want ErrMisuse, or a loop until 0 never ends", n, err)
	}
	n, err := eng2.MoveMatching(r.ctx, backend.MoveFilter{Flow: "ver", Pin: 1}, 2, 10)
	if err != nil || n != 3 {
		t.Fatalf("MoveMatching moved %d: %v", n, err)
	}
	for _, ref := range olds {
		if err := workflow.Send(r.ctx, eng2, ref, verOK, "yes"); err != nil {
			t.Fatal(err)
		}
	}
	r.idle(eng2)
	for _, ref := range olds {
		if s := r.status(ref); s != journal.RunDone {
			t.Fatalf("moved run is %s", s)
		}
	}
}

// An alert on runs that nothing serves is about those that waited for the given time.
func TestUnservedCountsFromTheOldestDueRun(t *testing.T) {
	r := newFakeRig(t)
	if _, err := verFlow(1).Start(r.ctx, r.eng, in{ID: "a"}); err != nil {
		t.Fatal(err)
	}
	unserved := func() int {
		vs, err := r.eng.Unserved(r.ctx, time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		return len(vs)
	}
	r.fk.Advance(time.Hour - time.Second)
	if n := unserved(); n != 0 {
		t.Errorf("%d versions are told of before the hour is over", n)
	}
	r.fk.Advance(time.Second)
	if n := unserved(); n != 1 {
		t.Errorf("%d versions are told of after an hour, want 1", n)
	}
}

// A Ref start is pinned to the flow's current version: the newest the fleet
// serves, or what versions.SetCurrent set.
func TestRefStartPinnedToCurrent(t *testing.T) {
	r := newFakeRig(t)
	r.worker(r.eng, defs(verFlow(1), verFlow(2)))
	r.idle(r.eng)
	ref := workflow.Ref[in, out]("ver")
	h, err := ref.Start(r.ctx, r.eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	if p := r.pinOf(h.Ref()); p != 2 {
		t.Fatalf("fleet pin %d, want 2", p)
	}
	if err := versions.SetCurrent(r.ctx, r.eng, "ver", 1, "test"); err != nil {
		t.Fatal(err)
	}
	h, err = ref.Start(r.ctx, r.eng, in{ID: "b"})
	if err != nil {
		t.Fatal(err)
	}
	if p := r.pinOf(h.Ref()); p != 1 {
		t.Fatalf("pin %d after SetCurrent(1)", p)
	}
	fv, err := versions.Read(r.ctx, r.eng.Backend(), "ver")
	if err != nil || fv.Current != 1 || len(fv.Log) == 0 {
		t.Fatalf("flow versions %+v %v", fv, err)
	}
}

// Histories from history.Read and WriteLive replay clean on the same bodies, and
// a body that adds a call is caught.
func TestReplayGate(t *testing.T) {
	r := newRig(t)
	v1 := verFlow(1)
	r.worker(r.eng, defs(v1))
	done, err := v1.Start(r.ctx, r.eng, in{ID: "done"})
	if err != nil {
		t.Fatal(err)
	}
	live, err := v1.Start(r.ctx, r.eng, in{ID: "live"})
	if err != nil {
		t.Fatal(err)
	}
	r.eventually("both waiting", func() bool {
		return r.status(done.Ref()) == journal.RunWaiting && r.status(live.Ref()) == journal.RunWaiting
	})
	if err := workflow.Send(r.ctx, r.eng, done.Ref(), verOK, "yes"); err != nil {
		t.Fatal(err)
	}
	if _, err := done.Result(r.ctx); err != nil {
		t.Fatal(err)
	}
	h, err := history.Read(r.ctx, r.eng.Backend(), done.Ref())
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if n, err := history.WriteLive(r.ctx, r.eng.Backend(), dir, []workflow.Definition{}, history.DoneSample(0)); err != nil || n != 1 {
		t.Fatalf("WriteLive wrote %d live runs: %v", n, err)
	}
	if n, err := history.WriteLive(r.ctx, r.eng.Backend(), t.TempDir(), []workflow.Definition{}, history.PerVersion(0)); err != nil || n != 1 {
		t.Fatalf("WriteLive wrote %d done runs: %v", n, err)
	}
	waits, err := workflowtest.LoadHistories(dir)
	if err != nil {
		t.Fatal(err)
	}
	n, err := history.WriteLive(r.ctx, r.eng.Backend(), dir, []workflow.Definition{})
	if err != nil || n != 2 {
		t.Fatalf("WriteLive wrote %d: %v", n, err)
	}
	hs, err := workflowtest.LoadHistories(dir)
	if err != nil || len(hs) != 2 {
		t.Fatalf("loaded %d: %v", len(hs), err)
	}
	hs = append(hs, h)
	if d := workflowtest.Replay(r.ctx, defs(v1), hs); len(d) != 0 {
		t.Fatalf("clean replay diverged: %v", d)
	}
	after := workflow.Define("ver", func(ctx workflow.Ctx, x in) (out, error) {
		if _, err := workflow.Run(ctx, "load", func(context.Context) (out, error) { return out{N: 1}, nil }); err != nil {
			return out{}, err
		}
		if _, err := workflow.Wait(ctx, "ok", verOK); err != nil {
			return out{}, err
		}
		_, err := workflow.Run(ctx, "audit", func(context.Context) (out, error) { return out{}, nil })
		return out{N: 1}, err
	}, workflow.Version(1), workflow.Accepts(verOK))
	if d := workflowtest.Replay(r.ctx, defs(after), waits); len(d) != 0 {
		t.Fatalf("a waiting run cannot show a call after its wait: %v", d)
	}
	if d := workflowtest.Replay(r.ctx, defs(after), hs); len(d) == 0 {
		t.Fatal("a call added after the wait replayed clean, though a done run was exported")
	}
	added := workflow.Define("ver", func(ctx workflow.Ctx, x in) (out, error) {
		if _, err := workflow.Run(ctx, "audit", func(context.Context) (out, error) { return out{}, nil }); err != nil {
			return out{}, err
		}
		if _, err := workflow.Run(ctx, "load", func(context.Context) (out, error) { return out{N: 1}, nil }); err != nil {
			return out{}, err
		}
		_, err := workflow.Wait(ctx, "ok", verOK)
		return out{N: 1}, err
	}, workflow.Version(1), workflow.Accepts(verOK))
	if d := workflowtest.Replay(r.ctx, defs(added), hs); len(d) == 0 {
		t.Fatal("a body that adds a call replayed clean")
	}
}

// A version whose body is registered with this engine counts as served even
// when no node that serves it is live (the backend alone would say no).
func TestVersionsServedHere(t *testing.T) {
	r := newFakeRig(t)
	v1 := verFlow(1)
	stop := r.stoppable(r.worker0(r.eng, v1))
	if _, err := v1.Start(r.ctx, r.eng, in{ID: "a"}); err != nil {
		t.Fatal(err)
	}
	r.advance(time.Second)
	stop()
	r.fk.Advance(10 * time.Minute)
	if count(r, r.engine(), 1).Served {
		t.Fatal("an engine with no body reads v1 served though no node is live")
	}
	here := r.engine()
	if err := here.Worker().Register(v1); err != nil {
		t.Fatal(err)
	}
	if c := count(r, here, 1); c.Runs != 1 || !c.Served {
		t.Fatalf("v1 here: %+v, want 1 run, served", c)
	}
}

// worker0 registers defs on a new worker of eng without starting it.
func (r *rig) worker0(eng *engine.Engine, ds ...workflow.Definition) *engine.Worker {
	r.t.Helper()
	w := eng.Worker()
	if err := w.Register(ds...); err != nil {
		r.t.Fatal(err)
	}
	return w
}

// The version new runs are pinned to is only set to one a live worker
// serves, unless forced, and only from the setting the operator read.
func TestVersionSettingIsGuarded(t *testing.T) {
	r := newRig(t)
	fl := tickFlow("vs-a")
	r.worker(r.eng, defs(fl))
	r.idle(r.eng)
	admin := r.engine() // another process: it knows the bodies from the fleet only
	if err := versions.SetCurrent(r.ctx, admin, "vs-a", 22, "op"); !errors.Is(err, workflow.ErrMisuse) {
		t.Errorf("a version nobody serves: %v, want ErrMisuse", err)
	}
	if err := versions.Ramp(r.ctx, admin, "vs-a", 22, 10, "op"); !errors.Is(err, workflow.ErrMisuse) {
		t.Errorf("a ramp to a version nobody serves: %v, want ErrMisuse", err)
	}
	read, err := versions.Read(r.ctx, admin.Backend(), "vs-a")
	if err != nil {
		t.Fatal(err)
	}
	if err := versions.SetCurrent(r.ctx, admin, "vs-a", fl.Version(), "op", versions.Reason("canary"), versions.Expect(read.Rev)); err != nil {
		t.Fatal(err)
	}
	if err := versions.SetCurrent(r.ctx, admin, "vs-a", fl.Version(), "other", versions.Expect(read.Rev)); !errors.Is(err, journal.ErrLeaseLost) {
		t.Errorf("a change from a stale read: %v, want ErrLeaseLost", err)
	}
	if err := versions.SetCurrent(r.ctx, admin, "vs-a", 22, "op", versions.Force()); err != nil {
		t.Errorf("forced: %v", err)
	}
	got, err := versions.Read(r.ctx, admin.Backend(), "vs-a")
	if err != nil || got.Current != 22 || got.Mode != "set" {
		t.Fatalf("%+v, %v", got, err)
	}
	reasons := 0
	for _, l := range got.Log {
		if l.Reason == "canary" && l.By == "op" {
			reasons++
		}
	}
	if reasons != 1 {
		t.Errorf("the log does not keep the reason: %+v", got.Log)
	}
}

// A worker that polls less often than LiveWithin still counts between two of its
// polls, so the flow does not move on to a
// version that this worker cannot run.
func TestALongPollKeepsAWorkerAlive(t *testing.T) {
	r := newFakeRig(t)
	v := func(n int) workflow.Definition {
		return workflow.Define("vs-poll", func(ctx workflow.Ctx, i in) (out, error) { return out{N: n}, nil }, workflow.Version(n))
	}
	const poll = 2 * time.Minute
	old, fresh := r.engine(engine.Poll(poll)), r.engine(engine.Poll(poll))
	r.worker(old, defs(v(1)), engine.LiveWithin(time.Second))
	r.idle(old)
	r.fk.Advance(poll - 10*time.Second) // the old worker's next poll is still to come
	r.worker(fresh, []workflow.Definition{v(1), v(2)}, engine.LiveWithin(time.Second))
	r.idle(fresh)
	got, err := versions.Read(r.ctx, r.be, "vs-poll")
	if err != nil || got.Current != 1 || len(got.Nodes) != 2 {
		t.Errorf("%+v, %v; want version 1, which both workers serve", got, err)
	}
}

// ManualVersions: the row a worker creates has its first current version and
// stays there when a newer worker comes.
func TestManualVersionsHoldsTheVersion(t *testing.T) {
	r := newRig(t)
	v := func(n int) workflow.Definition {
		return workflow.Define("vs-m", func(ctx workflow.Ctx, i in) (out, error) { return out{N: n}, nil }, workflow.Version(n))
	}
	w := r.worker(r.eng, defs(v(1)), engine.ManualVersions())
	r.idle(r.eng)
	_ = w.Drain(r.ctx)
	r.worker(r.eng, defs(v(2)), engine.ManualVersions(), engine.LiveWithin(time.Millisecond))
	r.idle(r.eng)
	got, err := versions.Read(r.ctx, r.eng.Backend(), "vs-m")
	if err != nil || got.Mode != "set" || got.Current != 1 {
		t.Fatalf("%+v, %v; want manual mode at version 1", got, err)
	}
}

// A schedule made at run time by a process with no worker fires; one flow
// and name declared twice by a worker is refused; a trigger starts now,
// whatever the schedule's jitter.
func TestScheduleOperations(t *testing.T) {
	r := newFakeRig(t)
	fl := tickFlow("vs-s")
	r.scheduled(r.eng, fl)
	r.idle(r.eng)
	if err := r.eng.PutSchedule(r.ctx, workflow.Schedule(fl, "report-17", hourly, in{ID: "17"}, workflow.Jitter(50*time.Minute))); err != nil {
		t.Fatalf("a schedule made at run time: %v", err)
	}
	if _, err := r.eng.TriggerSchedule(r.ctx, "vs-s", "report-17"); err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	if runs := r.runsOf("vs-s"); len(runs) != 1 || runs[0].Status != journal.RunDone {
		t.Fatalf("after a trigger: %+v, want one run done now", runs)
	}
	r.advance(time.Hour)
	r.advance(time.Hour)
	if n := len(r.runsOf("vs-s")); n < 2 {
		t.Errorf("%d runs after two hours: the schedule never fired", n)
	}
	d := workflow.Schedule(fl, "twice", hourly, in{ID: "x"})
	if err := r.engine().Worker().Schedule(d, d); !errors.Is(err, workflow.ErrMisuse) {
		t.Errorf("one schedule declared twice: %v, want ErrMisuse", err)
	}
}

// A deploy that raises the revision keeps the tick it missed.
func TestRevisionKeepsTheMissedTick(t *testing.T) {
	r := newFakeRig(t)
	fl := tickFlow("vs-r")
	w := r.scheduled(r.eng, fl, workflow.Schedule(fl, "nightly", hourly, in{ID: "1"}))
	r.idle(r.eng)
	_ = w.Drain(r.ctx)
	r.fk.Advance(90 * time.Minute)
	r.eng = r.engine()
	r.scheduled(r.eng, fl, workflow.Schedule(fl, "nightly", hourly, in{ID: "2"}, workflow.Revision(2)))
	r.idle(r.eng)
	if n := len(r.runsOf("vs-r")); n != 1 {
		t.Errorf("%d runs, want the one tick the deploy missed", n)
	}
}
