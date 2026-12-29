package workflow_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// shop is a bank and a courier that count what they were asked.
type shop struct {
	asked  int
	refuse map[string]error
}

func (s *shop) act(name string) rvAct {
	return rvAct{name, func(_ context.Context, in string) (string, error) {
		s.asked++
		return name + " " + in, s.refuse[name]
	}}
}

// saga charges, books a courier, and gives the money back when none comes.
func (s *shop) saga() workflow.Flow[string, string] {
	return workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", s.act("charge"), in); err != nil {
			return "", err
		}
		charge, _ := workflow.LastCall(ctx)
		label, err := workflow.Do(ctx, "courier", s.act("courier"), in)
		if err != nil {
			_, undo := workflow.Do(workflow.Compensating(ctx, charge), "refund", s.act("refund"), in)
			return "", errors.Join(err, undo)
		}
		return label, nil
	})
}

func (s *shop) run(st journal.InlineStore, opts ...workflow.InlineOption) (string, error) {
	return workflow.RunInline(bg, s.saga(), "42", append(opts, workflow.Store(st), workflow.RunIDOf("order-42"))...)
}

// A plain job that failed answers with its failure when it is run again, as a
// flow does, and runs nothing until it is reset (design 4.7, Resume).
func TestAFailedJobAnswersWithItsFailure(t *testing.T) {
	full := errors.New("the disk is full")
	codes := workflow.NewErrorCodes().MustRegister("app/full", full)
	st, ran, fails := journal.NewMemoryJournal(), 0, true
	job := workflow.Define("report", func(workflow.Ctx, string) (string, error) {
		if ran++; fails {
			return "", full
		}
		return "report", nil
	})
	run := func(opts ...workflow.InlineOption) (string, error) {
		return workflow.RunInline(bg, job, "may", append(opts, workflow.Store(st), workflow.RunIDOf("r"), workflow.WithErrors(codes))...)
	}
	_, first := run()
	fails = false
	for range 2 {
		_, err := run()
		var re *workflow.RunError
		if !errors.As(err, &re) || re.Status != workflow.StatusFailed || !re.Resumable || !errors.Is(err, full) || err.Error() != first.Error() || ran != 1 {
			t.Fatalf("%v (first %v), ran %d times", err, first, ran)
		}
	}
	if out, err := run(workflow.ResetFrom("~body")); out != "report" || err != nil || ran != 2 {
		t.Fatalf("%q %v, ran %d times", out, err, ran)
	}
}

// A run that may never be reset says so, and not how to reset it.
func TestAResetOfARunThatCannotBeReset(t *testing.T) {
	cancelled := func(st journal.InlineStore, run journal.RunID) {
		b, err := st.Begin(bg, journal.BeginRequest{Run: run, Operator: true})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := st.Settle(bg, b.Lease, journal.Settlement{Run: run, Status: journal.RunCancelled}); err != nil {
			t.Fatal(err)
		}
	}
	for _, refund := range []error{nil, errors.New("the connection broke")} {
		s, st := &shop{refuse: map[string]error{"courier": errors.New("no driver"), "refund": refund}}, journal.NewMemoryJournal()
		_, _ = s.run(st)
		cancelled(st, "order-42")
		asked := s.asked
		for _, key := range []string{"courier#0", "charge#0", "nobody#0"} {
			if _, err := s.run(st, workflow.ResetFrom(key)); !errors.Is(err, workflow.ErrRunEnded) || strings.Contains(err.Error(), "ResetFrom") || strings.Contains(err.Error(), "NextKey") {
				t.Errorf("from %s: %v", key, err)
			}
		}
		if s.asked != asked {
			t.Errorf("a refused reset asked for %d more", s.asked-asked)
		}
	}
	// A child whose refund ran is pointed to the run it is part of.
	s, st := &shop{refuse: map[string]error{"courier": errors.New("no driver")}}, journal.NewMemoryJournal()
	parent := workflow.Define("parent", func(ctx workflow.Ctx, in string) (string, error) {
		_ = workflow.Event(ctx, "note", "before")
		return workflow.Call(ctx, "kid", s.saga(), in)
	})
	_, _ = workflow.RunInline(bg, parent, "42", workflow.Store(st), workflow.RunIDOf("p"))
	v, err := st.View(bg, "p")
	if err != nil || len(v.Children) != 1 {
		t.Fatal(v.Children, err)
	}
	_, err = workflow.RunInline(bg, s.saga(), "42", workflow.Store(st), workflow.RunIDOf(v.Children[0].Run), workflow.ResetFrom("courier#0"))
	if !errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), "in the place of run p") {
		t.Fatalf("%v", err)
	}
}

// A body of another version gets ErrPinned from a failed job, as from a flow.
func TestAFailedJobOfAnotherVersion(t *testing.T) {
	st := journal.NewMemoryJournal()
	run := func(opts ...workflow.DefineOption) error {
		fl := workflow.Define("j", func(workflow.Ctx, string) (string, error) { return "", errors.New("broken") }, opts...)
		_, err := workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("r"))
		return err
	}
	if err := run(); err == nil || err.Error() != "broken" {
		t.Fatal(err)
	}
	if err := run(workflow.Version(2)); !errors.Is(err, workflow.ErrPinned) {
		t.Fatal(err)
	}
	if err := run(workflow.Version(2), workflow.UpgradeFrom(1)); err == nil || err.Error() != "broken" {
		t.Fatal(err)
	}
}

// A run that stopped as changed with no saved call, on an input that did not
// decode, is not continued: the refusal names the reset, and that works once
// the type reads the input (design 4.7, Resume).
func TestAChangedJobNamesTheWayOn(t *testing.T) {
	st, ran := journal.NewMemoryJournal(), 0
	type strict struct {
		N int
		M *int `workflow:"required"`
	}
	type mild struct {
		N int
		M *int
	}
	opts := []workflow.InlineOption{workflow.Store(st), workflow.RunIDOf("r")}
	step := func(ctx workflow.Ctx) (string, error) {
		return workflow.Run(ctx, "a", func(context.Context) (string, error) { ran++; return "ok", nil })
	}
	if _, err := workflow.RunInline(bg, workflow.Define("f", func(ctx workflow.Ctx, _ strict) (string, error) { return step(ctx) }), strict{N: 1}, opts...); !errors.Is(err, workflow.ErrChanged) || ran != 0 {
		t.Fatal(err, ran)
	}
	fixed := workflow.Define("f", func(ctx workflow.Ctx, _ mild) (string, error) { return step(ctx) })
	if _, err := workflow.RunInline(bg, fixed, mild{N: 1}, opts...); !errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), `reset it from "~body"`) || ran != 0 {
		t.Fatalf("%v, ran %d times", err, ran)
	}
	if out, err := workflow.RunInline(bg, fixed, mild{N: 1}, append(opts, workflow.ResetFrom("~body"))...); out != "ok" || err != nil || ran != 1 {
		t.Fatalf("%q %v, ran %d times", out, err, ran)
	}
}
