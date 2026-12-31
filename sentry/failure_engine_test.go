package sentry_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	sentrygo "github.com/getsentry/sentry-go"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/sentry"
)

// TestEngineFailedJob: on the engine a failed plain job is one event, and its
// labels stay out unless chosen.
func TestEngineFailedJob(t *testing.T) {
	rep, tr := runOnEngine(t, func(*engine.Engine) []sentry.Option { return nil }, map[string]string{"tenant": "t1"})
	ev := flushed(t, rep, tr)
	if len(ev) != 1 {
		t.Fatalf("events: %d, want 1", len(ev))
	}
	if ev[0].Tags[sentry.TagFlow] != "mailer" || ev[0].Tags[sentry.TagStatus] != "failed" {
		t.Errorf("tags %v", ev[0].Tags)
	}
	if _, ok := ev[0].Tags[sentry.TagLabelPrefix+"tenant"]; ok {
		t.Error("a label was sent without WithLabels")
	}
}

// A run cancelled while a pass runs it is no failure, even when that pass
// then fails: the store ends the run cancelled, and the notice says so. The
// same run, not cancelled, is reported once.
func TestCancelledWhileRunningIsNoFailure(t *testing.T) {
	for _, c := range []struct {
		name   string
		cancel bool
		status workflow.RunStatus
		events int
	}{
		{"cancelled", true, workflow.StatusCancelled, 0},
		{"left alone", false, workflow.StatusFailed, 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			rep, tr := started(t)
			eng := engine.New(memory.New(), engine.Poll(5*time.Millisecond), engine.Observe(rep.Observer()))
			entered, goOn := make(chan struct{}), make(chan struct{})
			fl := workflow.Define("midway", func(ctx workflow.Ctx, in card) (string, error) {
				if _, err := workflow.Run(ctx, "work", func(context.Context) (int, error) {
					close(entered)
					<-goOn
					return 1, nil
				}); err != nil {
					return "", err
				}
				return "", errors.New("down")
			})
			w := eng.Worker()
			if err := w.Register(fl); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() { done <- w.Start(ctx) }()
			h, err := fl.Start(ctx, eng, card{})
			if err != nil {
				t.Fatal(err)
			}
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal("the run never started")
			}
			if c.cancel {
				if err := eng.Cancel(ctx, h.Ref()); err != nil {
					t.Fatal(err)
				}
			}
			close(goOn)
			if err := w.Idle(ctx); err != nil {
				t.Fatal(err)
			}
			if row, err := eng.Get(ctx, h.Ref()); err != nil || row.Status != c.status {
				t.Fatalf("the run is %s (%v), want %s", row.Status, err, c.status)
			}
			if ev := flushed(t, rep, tr); len(ev) != c.events {
				t.Errorf("%d events, want %d: %v", len(ev), c.events, ev)
			}
			if err := w.Drain(ctx); err != nil {
				t.Fatal(err)
			}
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		})
	}
}

// TestEngineResumedFailTwice: on the memory engine under a fake clock, a run
// that fails, is resumed with engine.Resume and fails again is two events.
func TestEngineResumedFailTwice(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	var failed atomic.Int32
	failing := workflow.Define("resumed", func(ctx workflow.Ctx, in card) (string, error) {
		return workflow.Run(ctx, "send", func(context.Context) (string, error) {
			return "", errors.New("smtp down")
		}, workflow.Retry(workflow.RetryPolicy{Attempts: 1}))
	})
	fk := clock.NewFake(time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC))
	rep, tr := started(t)
	eng := engine.New(memory.New(memory.WithClock(fk)), engine.Clock(fk), engine.Poll(10*time.Millisecond),
		engine.Observe(func(o workflow.Observed) {
			rep.Observer()(o) // before the count the test waits for
			if o.Status == workflow.StatusFailed && o.Left == journal.PassSettled {
				failed.Add(1)
			}
		}))
	w := eng.Worker()
	if err := w.Register(failing); err != nil {
		t.Fatal(err)
	}
	errc := make(chan error, 1)
	go func() { errc <- w.Start(ctx) }()
	idle := func() { // all that is due has run, and its notices are told
		t.Helper()
		if err := w.Idle(ctx); err != nil {
			t.Fatal(err)
		}
	}
	h, err := failing.Start(ctx, eng, card{Number: secret})
	if err != nil {
		t.Fatal(err)
	}
	idle()
	if n := failed.Load(); n != 1 {
		t.Fatalf("the run failed %d times, want 1", n)
	}
	if err := eng.Resume(ctx, h.Ref()); err != nil {
		t.Fatal(err)
	}
	idle()
	if n := failed.Load(); n != 2 {
		t.Fatalf("the resumed run failed %d times in all, want 2", n)
	}
	ev := flushed(t, rep, tr)
	if len(ev) != 2 {
		t.Fatalf("events %d, want 2: the run failed, was resumed and failed again", len(ev))
	}
	for _, e := range ev {
		if e.Tags[sentry.TagStatus] != "failed" {
			t.Errorf("status tag %q", e.Tags[sentry.TagStatus])
		}
	}
	if err := w.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-errc; err != nil {
		t.Fatal(err)
	}
}

// TestAdmissionFailResumedElsewhere: a run that fails at admission, is
// resumed by an operator's engine this Reporter does not watch, and fails at
// admission again is two events. The two engines share one memory backend.
func TestAdmissionFailResumedElsewhere(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	var bad atomic.Bool
	var waiting, failed atomic.Int32
	admit := workflow.Define("admit", func(ctx workflow.Ctx, in card) (string, error) {
		if _, err := workflow.Run(ctx, "first", func(context.Context) (string, error) { return "ok", nil }); err != nil {
			return "", err
		}
		if err := workflow.Sleep(ctx, "nap", time.Second); err != nil {
			return "", err
		}
		return "done", nil
	}).LimitBy(1, func(card) string {
		if bad.Load() {
			return "~bad" // a key the flow may not use: admission fails the run
		}
		return "admit:k"
	})
	fk := clock.NewFake(time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC))
	be := memory.New(memory.WithClock(fk))
	opts := []engine.Option{engine.Clock(fk), engine.Poll(10 * time.Millisecond)}
	rep, tr := started(t)
	eng := engine.New(be, append(opts, engine.Observe(func(o workflow.Observed) {
		rep.Observer()(o) // before the count the test waits for
		switch {
		case o.Status == workflow.StatusWaiting:
			waiting.Add(1)
		case o.Status == workflow.StatusFailed:
			failed.Add(1)
		}
	}))...)
	operator := engine.New(be, opts...)
	w := eng.Worker()
	if err := w.Register(admit); err != nil {
		t.Fatal(err)
	}
	errc := make(chan error, 1)
	go func() { errc <- w.Start(ctx) }()
	h, err := admit.Start(ctx, eng, card{Number: secret})
	if err != nil {
		t.Fatal(err)
	}
	idle := func(count *atomic.Int32, want int32, what string) { // all that is due has run, and its notices are told
		t.Helper()
		if err := w.Idle(ctx); err != nil {
			t.Fatal(err)
		}
		if n := count.Load(); n != want {
			t.Fatalf("the run was told %s %d times, want %d", what, n, want)
		}
	}
	idle(&waiting, 1, "waiting")
	bad.Store(true)
	fk.Advance(time.Second) // its nap is over
	idle(&failed, 1, "failed")
	if err := operator.Resume(ctx, h.Ref()); err != nil {
		t.Fatal(err)
	}
	idle(&failed, 2, "failed")
	if got := len(flushed(t, rep, tr)); got != 2 {
		t.Fatalf("events %d, want 2: the run failed at admission twice", got)
	}
	if err := w.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-errc; err != nil {
		t.Fatal(err)
	}
}

// deadNode is a node that died holding its first claim: it never renews a
// lease and claims nothing more, so the lease runs out under the fake clock
// while its call still runs.
type deadNode struct {
	*memory.Backend
	claimed atomic.Bool
}

func (d *deadNode) Renew(context.Context, workflow.RunID, journal.Lease, time.Duration) (bool, error) {
	return false, nil
}

func (d *deadNode) Claim(ctx context.Context, req backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
	if d.claimed.Load() {
		return nil, nil, nil
	}
	c, changes, err := d.Backend.Claim(ctx, req)
	if len(c) > 0 {
		d.claimed.Store(true)
	}
	return c, changes, err
}

// hangAction blocks until release is closed, whatever its ctx says.
type hangAction struct {
	entered chan<- struct{}
	release <-chan struct{}
}

func (hangAction) Name() string { return "card.hang" }
func (h hangAction) Run(context.Context, card) (string, error) {
	h.entered <- struct{}{}
	<-h.release
	return "", errDeclined
}

// TestAbandonedBothForms: a call found running after MaxReclaims crashes of
// its worker fails with the code abandoned, and its run's event is the same
// from what the engine hands its Observer and from the RunError Result
// rebuilds: the call's key, the code and the fingerprint.
func TestAbandonedBothForms(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	entered, release := make(chan struct{}, 1), make(chan struct{})
	defer close(release)
	hanging := workflow.Define("hanging", func(ctx workflow.Ctx, in card) (string, error) {
		return workflow.Do(ctx, "charge", hangAction{entered: entered, release: release}, in, workflow.Retry(workflow.RetryPolicy{Attempts: 1}))
	})
	fk := clock.NewFake(time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC))
	be := memory.New(memory.WithClock(fk))
	opts := []engine.Option{engine.Clock(fk), engine.Poll(10 * time.Millisecond), engine.Lease(time.Second), engine.MaxReclaims(1)}
	dying := engine.New(&deadNode{Backend: be}, opts...)
	dctx, stopDying := context.WithCancel(ctx)
	defer stopDying()
	dw := dying.Worker()
	if err := dw.Register(hanging); err != nil {
		t.Fatal(err)
	}
	go func() { _ = dw.Start(dctx) }() // its pass never ends: the call hangs until release
	h, err := hanging.Start(ctx, dying, card{Number: secret})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("the call never started")
	}

	rep, tr := started(t)
	alive := engine.New(be, append(opts, engine.Observe(rep.Observer()))...)
	w := alive.Worker()
	if err := w.Register(hanging); err != nil {
		t.Fatal(err)
	}
	errc := make(chan error, 1)
	go func() { errc <- w.Start(ctx) }()
	for { // until the dead node's lease has run out and the other found the run
		row, err := alive.Get(ctx, h.Ref())
		if err != nil {
			t.Fatal(err)
		}
		if row.Status.Stopped() {
			break
		}
		fk.Advance(100 * time.Millisecond)
		if err := w.Idle(ctx); err != nil {
			t.Fatal(err)
		}
	}
	_, runErr := h.Result(ctx)
	var re *workflow.RunError
	if !errors.As(runErr, &re) {
		t.Fatalf("Result: %T %v", runErr, runErr)
	}
	// Result returns once the end is saved, and the observer is told after that:
	// the worker is drained first, so the event is in.
	if err := w.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-errc; err != nil {
		t.Fatal(err)
	}
	var live *sentrygo.Event
	for _, e := range flushed(t, rep, tr) {
		if e.Tags[sentry.TagWhat] == "run" {
			live = e
		}
	}
	if live == nil {
		t.Fatal("no run event")
	}
	rebuilt := rebuiltEvent(t, hanging.Name(), re)
	sameEvents(t, bothCase{fl: hanging, call: "charge", kind: sentry.TypeCall, code: re.Code}, live, rebuilt)
	if !slices.Contains(strings.Split(re.Code, "+"), "abandoned") {
		t.Errorf("code %q, want abandoned", re.Code)
	}
}
