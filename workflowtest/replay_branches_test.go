package workflowtest_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/workflowtest"
)

// The gate says the same of a changed call, whichever of two branches comes first: the one with
// the change, or the one with the call that the run failed on.

// pays succeeds, and refuses the input "no".
type pays struct{}

func (pays) Name() string { return "pays" }
func (pays) Keyed() bool  { return true }
func (pays) Run(ctx context.Context, in string) (string, error) {
	_, _ = workflow.CallKey(ctx)
	if in == "no" {
		return "", workflow.Permanent(errors.New("refused"))
	}
	return "paid " + in, nil
}

// paysAs is pays with another type of result.
type paysAs[T any] struct{ pays }

func (paysAs[T]) Run(context.Context, string) (v T, err error) {
	return v, errors.New("a replay ran it")
}

func payX(in string) func(workflow.Ctx) (string, error) {
	return func(ctx workflow.Ctx) (string, error) { return workflow.Do(ctx, "x", pays{}, in) }
}

func payXAs[T any](ctx workflow.Ctx) (string, error) {
	_, err := workflow.Do(ctx, "x", paysAs[T]{}, "10")
	return "", err
}

// twoBranches makes x and y in a branch each, and y is refused. isXFirst says which branch
// comes to its call first.
func twoBranches(isXFirst bool, x func(workflow.Ctx) (string, error)) workflow.Flow[string, string] {
	return flow(func(ctx workflow.Ctx, _ string) (string, error) {
		xOver, yOver := make(chan struct{}), make(chan struct{})
		a := workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) {
			defer close(xOver)
			if !isXFirst {
				<-yOver
			}
			return x(ctx)
		})
		b := workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) {
			defer close(yOver)
			if isXFirst {
				<-xOver
			}
			return workflow.Do(ctx, "y", pays{}, "no")
		})
		_, errX := a.Get(ctx)
		_, errY := b.Get(ctx)
		return "", errors.Join(errX, errY)
	})
}

// replayed is what the gate says of the history under the flow, "" when it passes.
func replayed(h workflowtest.History, fl workflow.Definition, opts ...workflowtest.ReplayOption) string {
	var says []string
	for _, d := range workflowtest.Replay(context.Background(), []workflow.Definition{fl}, []workflowtest.History{h}, opts...) {
		says = append(says, d.Reason)
	}
	return strings.Join(says, "; ")
}

func failedOn(t *testing.T, h workflowtest.History, key string) {
	t.Helper()
	if h.Status != journal.RunFailed || h.Anchor != key {
		t.Fatalf("the run is %s, and failed on %q, want %s", h.Status, h.Anchor, key)
	}
}

func TestReplayReportsAChangedCallInAnotherBranch(t *testing.T) {
	h := history(t, twoBranches(true, payX("10")))
	failedOn(t, h, "y#0")
	for _, isXFirst := range []bool{true, false} {
		if says := replayed(h, twoBranches(isXFirst, payX("10"))); says != "" {
			t.Errorf("x first %v: the same code, and the gate says %q", isXFirst, says)
		}
		for what, x := range map[string]func(workflow.Ctx) (string, error){
			"another input": payX("11"), "another type of result": payXAs[int], "no call x": func(workflow.Ctx) (string, error) { return "", nil },
		} {
			if says := replayed(h, twoBranches(isXFirst, x)); !strings.Contains(says, "x#0") {
				t.Errorf("x first %v, %s: the gate says %q, want x#0 in it", isXFirst, what, says)
			}
		}
	}
}

// Why the gate has to report it: a reset from y, the normal repair, keeps x, and the new code
// stops as changed on it.
func TestACallThatTheGateReportsStopsTheRunAfterAReset(t *testing.T) {
	ctx, store, id := context.Background(), journal.NewMemoryJournal(), workflow.RunID("two")
	if _, err := workflow.RunInline(ctx, twoBranches(true, payX("10")), "", workflow.Store(store), workflow.RunIDOf(id)); err == nil {
		t.Fatal("setting: the run has to fail")
	}
	h, err := store.View(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	failedOn(t, h, "y#0")
	if says := replayed(h, twoBranches(false, payX("11"))); !strings.Contains(says, "x#0") {
		t.Errorf("the gate says %q, want x#0 in it", says)
	}
	_, err = workflow.RunInline(ctx, twoBranches(true, payX("11")), "", workflow.Store(store), workflow.RunIDOf(id), workflow.ResetFrom("y#0"))
	if !errors.Is(err, workflow.ErrChanged) || !strings.Contains(err.Error(), "x#0") {
		t.Errorf("a reset from y#0 with the new code: %v, want ErrChanged on x#0", err)
	}
}

// A taken signal that no longer decodes names no call, and is reported all the same.
func TestReplayReportsASignalThatABranchCameBefore(t *testing.T) {
	refused := func(ctx workflow.Ctx) (string, error) { return workflow.Do(ctx, "y", pays{}, "no") }
	h := history(t, flow(func(ctx workflow.Ctx, _ string) (string, error) {
		if _, err := workflow.Wait(ctx, "w", yes); err != nil {
			return "", err
		}
		return workflow.Go(ctx, refused).Get(ctx)
	}), `"ok"`)
	failedOn(t, h, "y#0")
	number := workflow.NewSignal[int]("yes")
	says := replayed(h, workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		over := make(chan struct{})
		y := workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) { defer close(over); return refused(ctx) })
		<-over
		if _, err := workflow.Wait(ctx, "w", number); err != nil {
			return "", err
		}
		return y.Get(ctx)
	}, workflow.Accepts(number)))
	if !strings.Contains(says, "w#0") {
		t.Errorf("the gate says %q, want w#0 in it", says)
	}
}

// What a body does about the failure is free to change, also while a branch had no turn yet.
func TestReplayLetsABranchGoOnBeforeWhatFollowsTheFailure(t *testing.T) {
	body := func(alert string, x func(workflow.Ctx) (string, error), isXFirst bool) workflow.Flow[string, string] {
		return flow(func(ctx workflow.Ctx, _ string) (string, error) {
			over := make(chan struct{})
			a := workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) { defer close(over); return x(ctx) })
			if isXFirst {
				<-over
			}
			_, err := workflow.Do(ctx, "y", pays{}, "no")
			_, _ = send(ctx, "alert", alert)
			_, errX := a.Get(ctx)
			return "", errors.Join(err, errX)
		})
	}
	h := history(t, body("ops", payX("10"), true))
	failedOn(t, h, "y#0")
	if says := replayed(h, body("sales", payX("10"), false), workflowtest.InOrder()); says != "" {
		t.Errorf("another alert: the gate says %q", says)
	}
	if says := replayed(h, body("sales", payX("11"), false), workflowtest.InOrder()); !strings.Contains(says, "x#0") {
		t.Errorf("another alert and another x: the gate says %q, want x#0 in it", says)
	}
}

// slow is a result that decodes only once the replay came to its end, and then does not fit.
type slow struct{}

var replayEnded = make(chan struct{}) // a type has no other way to hear of it

func (*slow) UnmarshalJSON([]byte) error {
	<-replayEnded
	return errors.New("another type")
}

// A new call ends the replay. A branch that is still reading its saved result then is heard.
func TestANewCallDoesNotHideAChangedOne(t *testing.T) {
	body := func(x func(workflow.Ctx) (string, error), ended func()) workflow.Flow[string, string] {
		return flow(func(ctx workflow.Ctx, _ string) (string, error) {
			defer ended()
			a := workflow.Go(ctx, x)
			if _, err := workflow.Do(ctx, "y", pays{}, "no"); err != nil {
				_, _ = send(ctx, "alert", "ops")
			}
			return a.Get(ctx)
		})
	}
	h := history(t, flow(func(ctx workflow.Ctx, _ string) (string, error) {
		if _, err := workflow.Go(ctx, payX("10")).Get(ctx); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "y", pays{}, "no")
	}))
	failedOn(t, h, "y#0")
	if says := replayed(h, body(payXAs[slow], func() { close(replayEnded) })); !strings.Contains(says, "x#0") {
		t.Errorf("the gate says %q, want x#0 in it", says)
	}
}
