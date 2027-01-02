package contracttest

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// A second ContinueAsNew in a deferred function does not replace the first.
func TestASecondContinueInADefer(t *testing.T) {
	fl := workflow.Define("f", func(ctx workflow.Ctx, n int) (int, error) {
		if n > 0 {
			return n, nil
		}
		defer func() { _ = workflow.Ref[int, int]("f").ContinueAsNew(ctx, 99) }()
		return 0, workflow.Ref[int, int]("f").ContinueAsNew(ctx, 1)
	})
	out, err := workflow.RunInline(bg, fl, 0)
	if out != 1 {
		t.Fatalf("the generation continues with %d, %v", out, err)
	}
}

// The Observer sees "continued".
func TestAnObserverSeesContinued(t *testing.T) {
	var got []string
	fl := workflow.Define("f", func(ctx workflow.Ctx, n int) (int, error) {
		if n > 0 {
			return n, nil
		}
		return 0, workflow.Ref[int, int]("f").ContinueAsNew(ctx, 1)
	})
	_, _ = workflow.RunInline(bg, fl, 0, workflow.Observe(func(o workflow.Observed) { got = append(got, string(o.Status)) }))
	if !strings.Contains(fmt.Sprint(got), "continued") {
		t.Fatalf("statuses %v", got)
	}
}

// The continued event names both generations, and what follows names the new one.
func TestContinuedNamesBothGenerations(t *testing.T) {
	var from, to, next string
	fl := workflow.Define("f", func(ctx workflow.Ctx, n int) (int, error) {
		if n > 0 {
			return n, nil
		}
		return 0, workflow.Ref[int, int]("f").ContinueAsNew(ctx, 1)
	})
	if _, err := workflow.RunInline(bg, fl, 0, workflow.Observe(func(o workflow.Observed) {
		if o.Status == journal.RunContinued {
			from, to = o.Instance, o.Next
		} else if to != "" && next == "" {
			next = o.Instance
		}
	})); err != nil {
		t.Fatal(err)
	}
	if from == "" || to == "" || from == to || next != to {
		t.Fatalf("from %q to %q, then %q", from, to, next)
	}
}

// parcelStage is in the state of a parcel: nil can be read, and what has a value can be
// written and never read.
type parcelStage interface{ StageName() string }

type packedStage struct{ Box int }

func (packedStage) StageName() string { return "packed" }

type parcelState struct {
	Order string
	Stage parcelStage
}

// stampedState has a field that a reader needs and that is left out when it is empty.
type stampedState struct {
	Order string
	Stamp string `json:",omitempty" workflow:"required"`
}

// An input that the flow could not read is refused in the generation that gives it, also
// when it is written through a Ref with another type: that generation can be reset, and the
// next one could only stop, with this input for ever.
func TestContinueAsNewRefusesAnInputNobodyCanRead(t *testing.T) {
	t.Run("a value that is never read", func(t *testing.T) {
		unreadableNext(t, parcelState{Order: "1"}, func(ctx workflow.Ctx, in parcelState) error {
			in.Stage = packedStage{Box: 7}
			return workflow.Ref[parcelState, string]("orders").ContinueAsNew(ctx, in)
		})
	})
	t.Run("a required value left out", func(t *testing.T) {
		unreadableNext(t, stampedState{Order: "1", Stamp: "s"}, func(ctx workflow.Ctx, in stampedState) error {
			in.Stamp = ""
			return workflow.Ref[stampedState, string]("orders").ContinueAsNew(ctx, in)
		})
	})
	t.Run("another type", func(t *testing.T) {
		unreadableNext(t, stampedState{Order: "1", Stamp: "s"}, func(ctx workflow.Ctx, _ stampedState) error {
			return workflow.Ref[map[string]int, string]("orders").ContinueAsNew(ctx, map[string]int{"Order": 1, "Stamp": 2})
		})
	})
}

// unreadableNext runs a flow whose first code goes on with an input that it cannot read,
// and then mends that code: the run is still in its first generation, and a reset ends it.
func unreadableNext[In any](t *testing.T, first In, goOn func(workflow.Ctx, In) error) {
	t.Helper()
	mended, charges := false, 0
	fl := workflow.Define("orders", func(ctx workflow.Ctx, in In) (string, error) {
		if workflow.Info(ctx).Generation > 1 {
			t.Error("the next generation ran")
		}
		if _, err := workflow.Run(ctx, "charge", func(context.Context) (int, error) { charges++; return charges, nil }); err != nil {
			return "", err
		}
		if _, err := workflow.Run(ctx, "look", func(context.Context) (int, error) { return 1, nil }); err != nil {
			return "", err
		}
		if mended {
			return "done", nil
		}
		return "", goOn(ctx, in)
	})
	st := journal.NewMemoryJournal()
	_, err := workflow.RunInline(bg, fl, first, workflow.Store(st), workflow.RunIDOf("r"))
	if !errors.Is(err, workflow.ErrMisuse) || !errors.Is(err, workflow.ErrDecode) {
		t.Errorf("the run ended with %v, want ErrMisuse and ErrDecode", err)
	}
	v, verr := st.View(bg, "r")
	if verr != nil {
		t.Fatal(verr)
	}
	if v.Generation != 1 || v.Status != journal.RunFailed {
		t.Fatalf("the run is %s in generation %d, want failed in 1", v.Status, v.Generation)
	}
	mended = true
	out, err := workflow.RunInline(bg, fl, first, workflow.Store(st), workflow.RunIDOf("r"), workflow.ResetFrom("look#0"))
	if out != "done" || err != nil || charges != 1 {
		t.Errorf("after a reset with other code: %q, %v, %d charges; want done and one", out, err, charges)
	}
}
