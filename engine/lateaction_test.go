package engine_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/history"
	"github.com/ubgo/workflow/journal"
)

// lateSave is lateAnswers whose saves may be answered late too, and which counts
// the saves and the admissions of the first pass.
type lateSave struct {
	*lateAnswers
	saved           func() // called once, after the save lateAt of all passes, or the first
	lateAt, puts    int
	saves, admitted int
	down            error // what the store's clock answers once, from the first claim on
}

func (b *lateSave) Put(ctx context.Context, run journal.RunID, l journal.Lease, recs ...journal.Record) error {
	err := b.lateAnswers.Put(ctx, run, l, recs...)
	if b.took.Load() == 1 {
		b.saves++
	}
	if b.puts++; b.puts >= b.lateAt && b.saved != nil {
		f := b.saved
		b.saved = nil
		f()
	}
	return err
}

func (b *lateSave) Admit(ctx context.Context, a backend.Admission) (bool, []journal.Change, error) {
	if b.took.Load() == 1 {
		b.admitted++
	}
	return b.lateAnswers.Admit(ctx, a)
}

func (b *lateSave) Now(ctx context.Context) (time.Time, error) {
	if b.down != nil && b.took.Load() == 1 {
		err := b.down
		b.down = nil
		b.over.Store(true) // this pass writes nothing: the run comes back at its lease's end
		return time.Time{}, err
	}
	return b.lateAnswers.Now(ctx)
}

// A call's action does not start once the lease ran out, though the body began in
// time: the save that it runs, or a Before hook, took too long. It runs once,
// under the next claim.
func TestALateSaveBeginsNoAction(t *testing.T) {
	for _, c := range []struct {
		name  string
		saves int // of the first pass
	}{{"the save is answered late, and taken back", 2}, {"a Before takes long", 0}} {
		t.Run(c.name, func(t *testing.T) {
			r := newFakeRig(t)
			be := &lateSave{lateAnswers: newLateAnswers(r.be)}
			late := func() { r.fk.Advance(lateLease + time.Second); be.over.Store(true) } // the next claim may take the run
			var hook workflow.Hooks
			if c.saves == 0 {
				before := late
				hook.Before = func(ctx context.Context, _ workflow.CallInfo) context.Context { be.first(&before); return ctx }
			} else {
				be.saved = late
			}
			eng := engine.New(be, engine.Clock(unheard{r.fk, 0}), engine.Log(r.log), engine.Lease(lateLease), engine.Hook(hook))
			var under []int32
			fl := workflow.Define("late-save", func(ctx workflow.Ctx, _ in) (int, error) {
				return workflow.Run(ctx, "charge", func(context.Context) (int, error) { under = append(under, be.took.Load()); return 1, nil })
			})
			h, err := fl.Start(r.ctx, eng, in{})
			if err != nil {
				t.Fatal(err)
			}
			r.worker(eng, defs(fl), engine.Slots(1))
			if _, err := h.Result(r.ctx); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(under, []int32{2}) || be.saves != c.saves {
				t.Errorf("the action ran under the claims %v after %d saves of the first pass, want once, under the second, after %d", under, be.saves, c.saves)
			}
		})
	}
}

// A call whose action a late save kept from starting has no trace of it: no try,
// no dead worker and no doubt are counted, so neither the call's Until nor
// MaxReclaims ends the run for an action that never ran. What an earlier try left
// stays.
func TestALateSaveLeavesNoTrace(t *testing.T) {
	declined := errors.New("the provider is busy")
	for _, c := range []struct {
		name   string
		retry  workflow.RetryPolicy
		fails  bool // the action's first try fails, and may have acted
		undo   bool // the action is a compensation, whose start the store sets
		late   int  // the save answered late, counted over all passes
		tries  int
		unsure bool
	}{
		{"a first try", workflow.RetryPolicy{Attempts: 1}, false, false, 1, 1, false},
		{"a policy whose Until passes meanwhile", workflow.RetryPolicy{Attempts: 3, Until: lateLease / 2}, false, false, 1, 1, false},
		{"a compensation whose Until passes meanwhile", workflow.RetryPolicy{Attempts: 3, Until: lateLease / 2}, false, true, 3, 1, false},
		{"a try after one that may have acted", workflow.RetryPolicy{Attempts: 2}, true, false, 3, 2, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newFakeRig(t)
			be := &lateSave{lateAnswers: newLateAnswers(r.be)}
			be.lateAt, be.saved = c.late, func() { r.fk.Advance(lateLease + time.Second); be.over.Store(true) }
			eng := engine.New(be, engine.Clock(unheard{r.fk, 0}), engine.Log(r.log), engine.Lease(lateLease), engine.MaxReclaims(1))
			ran, fails := 0, c.fails
			fl := workflow.Define("late-trace", func(ctx workflow.Ctx, _ in) (int, error) {
				if c.undo {
					if _, err := workflow.Run(ctx, "pay", func(context.Context) (int, error) { return 1, nil }); err != nil {
						return 0, err
					}
					ref, _ := workflow.LastCall(ctx)
					ctx = workflow.Compensating(ctx, ref)
				}
				return workflow.Run(ctx, "charge", func(context.Context) (int, error) {
					ran++
					if fails {
						fails = false
						return 0, declined
					}
					return 1, nil
				}, workflow.Retry(c.retry))
			})
			h, err := fl.Start(r.ctx, eng, in{})
			if err != nil {
				t.Fatal(err)
			}
			r.worker(eng, defs(fl), engine.Slots(1))
			if _, err := h.Result(r.ctx); err != nil {
				t.Fatal(err)
			}
			x, err := history.Read(r.ctx, eng.Backend(), h.Ref())
			if err != nil {
				t.Fatal(err)
			}
			rec := x.Records[len(x.Records)-1]
			if be.saved != nil {
				t.Error("no save was answered late: the case proves nothing")
			}
			if c.undo && rec.Started.IsZero() {
				t.Error("the compensation has no start after its real try, so its Until would never end it")
			}
			if ran != c.tries || rec.Tries != c.tries || rec.Reclaims != 0 || rec.Unsure != c.unsure {
				t.Errorf("the action ran %d times; the record has %d tries, %d dead workers, unsure %v; want %d, %d, 0, %v", ran, rec.Tries, rec.Reclaims, rec.Unsure, c.tries, c.tries, c.unsure)
			}
		})
	}
}

// A host that stops between the save and the action lets the action run, within
// its grace: the lease still holds, and what is saved as running is not left so.
func TestAStopAfterTheSaveLetsTheActionRun(t *testing.T) {
	r := newFakeRig(t)
	be := &lateSave{lateAnswers: newLateAnswers(r.be), lateAt: 1}
	ctx, stop := context.WithCancel(r.ctx)
	defer stop()
	be.saved = stop
	eng := engine.New(be, engine.Clock(r.fk), engine.Log(r.log), engine.Lease(lateLease))
	ran := 0
	fl := workflow.Define("stop-save", func(ctx workflow.Ctx, _ in) (int, error) {
		return workflow.Run(ctx, "charge", func(context.Context) (int, error) { ran++; return 1, nil })
	})
	h, err := fl.Start(r.ctx, eng, in{})
	if err != nil {
		t.Fatal(err)
	}
	w := eng.Worker(engine.Slots(1))
	if err := w.Register(fl); err != nil {
		t.Fatal(err)
	}
	if err := w.Start(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	x, err := history.Read(r.ctx, eng.Backend(), h.Ref())
	if err != nil {
		t.Fatal(err)
	}
	if ran != 1 || len(x.Records) != 1 || x.Records[0].Status != journal.StatusDone || x.Records[0].Reclaims != 0 {
		t.Errorf("the action ran %d times, and the records are %+v; want it run once and saved as done", ran, x.Records)
	}
}

// A run claimed late asks for no slot of its limit, and keeps its place before the
// runs that were due after it.
func TestALateClaimKeepsItsPlace(t *testing.T) {
	r := newFakeRig(t)
	be := &lateSave{lateAnswers: newLateAnswers(r.be)}
	be.claimed = func() { r.fk.Advance(lateLease + time.Second) }
	eng := engine.New(be, engine.Clock(unheard{r.fk, 0}), engine.Log(r.log), engine.Lease(lateLease))
	var got []string
	fl := workflow.Define("late-place", func(_ workflow.Ctx, v string) (int, error) { got = append(got, v); return 1, nil }).
		LimitBy(1, func(string) string { return "k" })
	var hs []workflow.Handle[int]
	for _, v := range []string{"first", "second"} {
		h, err := fl.Start(r.ctx, eng, v)
		if err != nil {
			t.Fatal(err)
		}
		hs = append(hs, h)
		r.fk.Advance(time.Second)
	}
	r.worker(eng, defs(fl), engine.Slots(1))
	for _, h := range hs {
		if _, err := h.Result(r.ctx); err != nil {
			t.Fatal(err)
		}
	}
	if !slices.Equal(got, []string{"first", "second"}) || be.admitted != 0 {
		t.Errorf("the runs ran in the order %v, and the late pass asked for %d slots; want the order of their starts, and none", got, be.admitted)
	}
}

// A late pass that cannot give its run back, because the store does not tell the
// time, says so: the run comes back when its lease ends.
func TestALateGiveBackThatFailsIsLogged(t *testing.T) {
	r := newFakeRig(t)
	be := &lateSave{lateAnswers: newLateAnswers(r.be)}
	be.claimed = func() { r.fk.Advance(lateLease + time.Second); be.down = errors.New("the store is down") }
	eng := engine.New(be, engine.Clock(unheard{r.fk, 0}), engine.Log(r.log), engine.Lease(lateLease))
	fl := workflow.Define("late-down", func(workflow.Ctx, in) (int, error) { return 1, nil })
	h, err := fl.Start(r.ctx, eng, in{})
	if err != nil {
		t.Fatal(err)
	}
	r.worker(eng, defs(fl), engine.Slots(1))
	if _, err := h.Result(r.ctx); err != nil {
		t.Fatal(err)
	}
	if log := r.log.String(); !strings.Contains(log, "give back failed") || !strings.Contains(log, "the store is down") {
		t.Errorf("the log does not say that the give-back failed:\n%s", log)
	}
}
