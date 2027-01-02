package engine_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

// The tests in the files operating_*_test.go do what the pages for an operator
// tell people to do, step by step, and look at the runs afterwards.

// opsOK is the signal that the runs of these tests wait for.
var opsOK = workflow.NewSignal[string]("ok")

// deploy starts a new program with these flows on the rig's backend, and makes
// it the rig's engine. The function it returns stops that program; the end of the
// test does too.
func (r *rig) deploy(ds ...workflow.Definition) (stop func()) {
	r.t.Helper()
	r.eng = r.engine()
	stop = sync.OnceFunc(r.stoppable(r.worker0(r.eng, ds...)))
	r.t.Cleanup(stop)
	return stop
}

// ok sends opsOK to a run.
func (r *rig) ok(ref workflow.RunRef) {
	r.t.Helper()
	if err := workflow.Send(r.ctx, r.eng, ref, opsOK, "yes"); err != nil {
		r.t.Fatal(err)
	}
}

// is fails the test when the run has another status.
func (r *rig) is(when string, ref workflow.RunRef, want workflow.RunStatus) {
	r.t.Helper()
	if s := r.status(ref); s != want {
		r.t.Fatalf("%s: the run is %s, want %s", when, s, want)
	}
}

// The database is away for longer than a lease, while a call runs and a tick of a
// schedule comes due. The worker stops that call, and goes on by itself when the
// database is back: the saved call is not made again, the one that was cut is,
// under its first key, and the tick makes its one run.
func TestTheDatabaseIsAwayAndComesBack(t *testing.T) {
	r := newFakeRig(t)
	var away atomic.Bool
	r.eng = r.engineOn(&hooked{Backend: r.be, before: func(context.Context, string) error {
		if away.Load() {
			return errors.New("connection refused")
		}
		return nil
	}})
	var picked, tries atomic.Int32
	keys, entered, cut := make(chan string, 9), make(chan struct{}), make(chan struct{})
	charge := keyedFn{"charge", func(ctx context.Context, _ in) (out, error) {
		key, _ := workflow.CallKey(ctx)
		keys <- key
		if tries.Add(1) > 1 {
			return out{N: 7}, nil
		}
		close(entered)
		hold(t, ctx.Done())
		close(cut)
		return out{}, ctx.Err()
	}}
	pay := workflow.Define("ops-pay", func(ctx workflow.Ctx, v in) (out, error) {
		if _, err := workflow.Run(ctx, "pick", func(context.Context) (out, error) { return out{N: int(picked.Add(1))}, nil }); err != nil {
			return out{}, err
		}
		return workflow.Do(ctx, "charge", charge, v)
	})
	report := tickFlow("ops-report")
	w := r.worker0(r.eng, pay, report)
	if err := w.Schedule(workflow.Schedule(report, "hourly", hourly, in{ID: "x"})); err != nil {
		t.Fatal(err)
	}
	r.run(w)
	h, err := pay.Start(r.ctx, r.eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	recv(t, entered, "the charge")
	r.eventually("the renewal of the lease and the worker's poll to wait", func() bool { return r.fk.Pending() >= 2 })

	away.Store(true)
	r.fk.Advance(90 * time.Minute)
	recv(t, cut, "the end of the charge that lost its lease")
	if _, err := pay.Start(r.ctx, r.eng, in{ID: "b"}); err == nil {
		t.Error("a start without a database says nothing")
	}

	away.Store(false)
	r.advance(time.Minute)
	r.advance(time.Minute)
	r.is("the database is back", h.Ref(), journal.RunDone)
	if o, err := h.Result(r.ctx); err != nil || o.N != 7 {
		t.Errorf("the run ended with %v, %v, want 7", o, err)
	}
	if picked.Load() != 1 || tries.Load() != 2 {
		t.Errorf("the saved call was made %d times and the cut one %d, want 1 and 2", picked.Load(), tries.Load())
	}
	if first, second := recv(t, keys, "the first key"), recv(t, keys, "the second key"); first == "" || first != second {
		t.Errorf("the charge was asked for as %q and then as %q, want one key", first, second)
	}
	if runs := r.runsOf("ops-report"); len(runs) != 1 || !runs[0].Tick.Equal(epoch.Add(time.Hour)) || runs[0].Status != journal.RunDone {
		t.Errorf("the tick that came due meanwhile made %+v, want one done run", runs)
	}
	if n := len(r.runsOf("ops-pay")); n != 1 {
		t.Errorf("%d runs, want only the one that was started before", n)
	}
}

// A stop that is taken back: a worker drained with no time limit takes nothing
// new while its program goes on to start runs and to send signals. The drained
// worker does not start again; another one of the same engine does all of it, once.
func TestADrainIsTakenBack(t *testing.T) {
	r := newFakeRig(t)
	var loads atomic.Int32
	fl := workflow.Define("ops-back", func(ctx workflow.Ctx, _ in) (out, error) {
		if _, err := workflow.Run(ctx, "load", func(context.Context) (out, error) { return out{N: int(loads.Add(1))}, nil }); err != nil {
			return out{}, err
		}
		_, err := workflow.Wait(ctx, "ok", opsOK)
		return out{N: 1}, err
	}, workflow.Accepts(opsOK))
	report := tickFlow("ops-back-report")
	ready := func() *engine.Worker {
		w := r.worker0(r.eng, fl, report)
		if err := w.Schedule(workflow.Schedule(report, "hourly", hourly, in{ID: "x"})); err != nil {
			t.Fatal(err)
		}
		return w
	}
	old := ready()
	done := begin(r.ctx, old)
	first := startAll(r, fl, "a")[0]
	r.idle(r.eng)
	r.is("before the drain", first.Ref(), journal.RunWaiting)

	if err := old.Drain(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := stopped(t, done); err != nil {
		t.Fatalf("Start of the drained worker: %v", err)
	}
	r.ok(first.Ref())
	second := startAll(r, fl, "b")[0]
	r.advance(time.Hour) // over a tick
	if s := r.status(first.Ref()); s.Ended() || loads.Load() != 1 || len(r.runsOf("ops-back-report")) != 0 {
		t.Fatalf("while drained the first run is %s, with %d loads and %d ticks", s, loads.Load(), len(r.runsOf("ops-back-report")))
	}
	if err := old.Start(r.ctx); !errors.Is(err, workflow.ErrMisuse) {
		t.Errorf("a drained worker started again: %v, want ErrMisuse", err)
	}

	r.run(ready())
	r.idle(r.eng)
	r.is("taken back", first.Ref(), journal.RunDone)
	r.is("taken back", second.Ref(), journal.RunWaiting)
	r.ok(second.Ref())
	r.idle(r.eng)
	r.is("its signal came", second.Ref(), journal.RunDone)
	if loads.Load() != 2 {
		t.Errorf("%d loads by two runs", loads.Load())
	}
	if ts := r.ticksOf("ops-back-report"); !slices.EqualFunc(ts, []time.Time{epoch.Add(time.Hour)}, time.Time.Equal) {
		t.Errorf("the ticks %v ran, want the one that was missed", ts)
	}
}
