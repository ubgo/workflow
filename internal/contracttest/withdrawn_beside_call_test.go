package contracttest

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/journal"
)

// A branch charges at a provider with no key, which needs longer than the grace. Beside it
// the body takes the end of a child that an operator reset since the pass read it. The store
// refuses that take, and the run still has its lease: so the charge at work is waited for and
// its answer saved, as beside any other fault, and is not made a second time.
func TestACallBesideAWithdrawnEndIsNotForgotten(t *testing.T) {
	const grace = 10 * time.Millisecond
	began, answer := make(chan struct{}), make(chan struct{})
	var charged, kidTries atomic.Int32
	never := workflow.NewSignal[int]("never")
	kid := workflow.Define("kid", func(ctx workflow.Ctx, id string) (string, error) {
		if id == "waits" { // it keeps the group open, so the other one may be reset alone
			_, err := workflow.Wait(ctx, "never", never)
			return "", err
		}
		if kidTries.Add(1) == 1 {
			return "", errors.New("the first attempt fails")
		}
		return "second", nil
	}, workflow.Accepts(never))
	charge := plainAct("charge", func(context.Context, string) (string, error) {
		if charged.Add(1) > 1 {
			return "the second charge", nil
		}
		close(began)
		<-answer
		return "the charge", nil
	})
	st := journal.NewMemoryJournal()
	resetKid := func() error {
		v, err := st.View(bg, "p")
		if err != nil {
			return err
		}
		for _, l := range v.Children {
			c, err := st.View(bg, l.Run)
			if err != nil {
				return err
			}
			if c.Status != journal.RunFailed {
				continue
			}
			b, err := st.Begin(bg, journal.BeginRequest{Run: l.Run, Operator: true, Now: time.Now()})
			if err != nil {
				return err
			}
			_, err = st.Reset(bg, l.Run, b.Lease, journal.ResetRequest{From: journal.FromBody, Now: time.Now(), Inline: true})
			return err
		}
		return errors.New("no child failed")
	}
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		g, err := workflow.Spawn(ctx, "kids", kid, []string{"fails", "waits"}, workflow.ReportEach())
		if err != nil {
			return "", err
		}
		pay := workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) { return workflow.Do(ctx, "charge", charge, in) })
		if _, err := workflow.Run(ctx, "operator", func(context.Context) (bool, error) {
			<-began
			return true, resetKid()
		}); err != nil {
			return "", err
		}
		one, err := workflow.Wait(ctx, "one", g.Ended())
		if err != nil {
			return "", err
		}
		paid, err := pay.Get(ctx)
		return one.Out + ", " + paid, err
	})
	opts := []workflow.InlineOption{workflow.Store(st), workflow.RunIDOf("p"), workflow.Grace(grace)}
	first := make(chan error, 1)
	go func() { _, err := workflow.RunInline(bg, fl, "x", opts...); first <- err }()
	isEarly := false
	var err error
	select {
	case err = <-first:
		isEarly = true
	case <-time.After(50 * grace):
	}
	close(answer)
	if !isEarly {
		err = <-first
	}
	if !errors.Is(err, journal.ErrWithdrawn) {
		t.Fatalf("setting: the first pass ends with %v, want the take of a withdrawn end refused", err)
	}
	if isEarly {
		t.Errorf("the run was given back while its charge was still at work, though it had its lease")
	}
	out, err := workflow.RunInline(bg, fl, "x", opts...)
	if charged.Load() != 1 || out != "second, the charge" || err != nil {
		t.Errorf("charged %d times in one process that never died; the run returned %q, %v", charged.Load(), out, err)
	}
}

// The same beside a child that another process holds: its lease is not the one of the run that
// called it, which waits for its charge before it is given back.
func TestACallBesideAChildHeldElsewhereIsNotForgotten(t *testing.T) {
	const grace = 10 * time.Millisecond
	clk := clock.NewFake(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	never := workflow.NewSignal[int]("never")
	kid := workflow.Define("kid", func(ctx workflow.Ctx, _ string) (int, error) { return workflow.Wait(ctx, "never", never) }, workflow.Accepts(never))
	began, answer := make(chan struct{}), make(chan struct{})
	var tries atomic.Int32
	charge := plainAct("charge", func(context.Context, string) (string, error) {
		switch tries.Add(1) {
		case 1:
			return "", errors.New("the bank is away")
		case 2:
			close(began)
			<-answer
		}
		return "the charge", nil
	})
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) {
			return workflow.Do(ctx, "charge", charge, in, workflow.Retry(workflow.RetryPolicy{Attempts: 5, Initial: time.Minute}))
		})
		_, err := workflow.Call(ctx, "kid", kid, in)
		return "", err
	})
	st := journal.NewMemoryJournal()
	run := func() error {
		_, err := workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("p"), workflow.Grace(grace), workflow.Clock(clk))
		return err
	}
	if err := run(); !errors.Is(err, workflow.ErrWaiting) {
		t.Fatalf("setting: the run waits for the next try of its charge and for its child, and ended with %v", err)
	}
	v, err := st.View(bg, "p")
	if err != nil || len(v.Children) != 1 {
		t.Fatalf("setting: the run has %d children, %v", len(v.Children), err)
	}
	if _, err := st.Begin(bg, journal.BeginRequest{Run: v.Children[0].Run, Operator: true, Now: clk.Now()}); err != nil {
		t.Fatal(err)
	}
	clk.Advance(time.Hour)
	second := make(chan error, 1)
	go func() { second <- run() }()
	<-began
	isEarly := false
	select {
	case err = <-second:
		isEarly = true
	case <-time.After(50 * grace):
	}
	close(answer)
	if !isEarly {
		err = <-second
	}
	if !errors.Is(err, journal.ErrLeaseLost) {
		t.Fatalf("setting: the pass ends with %v, want the lease of the child refused", err)
	}
	if isEarly {
		t.Errorf("the run was given back while its charge was still at work, though it had its lease")
	}
	if v, err = st.View(bg, "p"); err != nil {
		t.Fatal(err)
	}
	i := slices.IndexFunc(v.Records, func(r journal.Record) bool { return r.Key == "charge#0" })
	if i < 0 || v.Records[i].Status != journal.StatusDone {
		t.Errorf("the charge answered, and its record is %+v", v.Records)
	}
}
