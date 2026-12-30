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
