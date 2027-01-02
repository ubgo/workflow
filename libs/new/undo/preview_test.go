package undo_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// Every effect a refusal names is in its Keys, and Skip takes them as they
// are; each effect undone has its undo run beside it, as Plan said.
func TestNotCoveredKeys(t *testing.T) {
	ctx := context.Background()
	b := &book{}
	charge, mail := act{name: "charge", keyed: true, book: b}, act{name: "mail", book: b}
	fl := workflow.Define("order", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "mail", mail, in)
	})
	store := newStore()
	if _, err := workflow.RunInline(ctx, fl, "o1", workflow.Store(store), workflow.RunIDOf("r")); err != nil {
		t.Fatal(err)
	}
	_, err := undo.Run(ctx, store, "r", nil)
	var nc *undo.NotCoveredError
	if !errors.As(err, &nc) || !slices.Equal(nc.Keys, []string{"charge#0", "mail#0"}) {
		t.Fatalf("refusal %v", err)
	}
	if res, err := undo.Run(ctx, store, "r", nil, undo.Skip(nc.Keys...)); err != nil || len(res.Undone) != 0 {
		t.Fatalf("with every key skipped: %+v %v", res, err)
	}
	plan, err := undo.Plan(ctx, store, "r", actions(t, charge, mail))
	if err != nil {
		t.Fatal(err)
	}
	res, err := undo.Run(ctx, store, "r", actions(t, charge, mail))
	if err != nil || len(plan.Effects) != 2 || !slices.Equal(res.Undone, []string{"mail#0", "charge#0"}) {
		t.Fatalf("planned %+v, did %+v (%v)", plan, res, err)
	}
	for i, e := range plan.Effects {
		if e.Key != res.Undone[i] || e.Undo != res.Runs[i] || e.Action+"#0" != e.Key {
			t.Fatalf("effect %d: planned %+v, did %s by %v", i, e, res.Undone[i], res.Runs[i])
		}
	}
}

// twoCharges is a run that charged, and then booked a seat whose undo fails.
func twoCharges(t *testing.T, b *book) (testStore, []undo.Action) {
	t.Helper()
	charge := act{name: "charge", keyed: true, book: b}
	seat := act{name: "seat", keyed: true, book: b, undoFail: func() error { return errors.New("the line is down") }}
	fl := workflow.Define("trip", func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", charge, in); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "seat", seat, in)
	})
	store := newStore()
	if _, err := workflow.RunInline(context.Background(), fl, "t1", workflow.Store(store), workflow.RunIDOf("t")); err != nil {
		t.Fatal(err)
	}
	return store, actions(t, charge, seat)
}

// stuckAt checks that the plan tells of the seat that Run stops there and how to go on,
// that Run does so, and that it gives the charge back once the seat is in Skip.
func stuckAt(t *testing.T, store testStore, acts []undo.Action, says string) {
	t.Helper()
	ctx := context.Background()
	plan, err := undo.Plan(ctx, store, "t", acts)
	if err != nil || len(plan.Effects) != 2 {
		t.Fatalf("the plan is %+v, %v; want two effects", plan, err)
	}
	for _, part := range []string{says, "ask the provider", "Skip"} {
		if got := plan.Effects[0].Stuck; !strings.Contains(got, part) {
			t.Errorf("the plan says of the seat %q, want %q in it", got, part)
		}
	}
	if got := plan.Effects[1].Stuck; got != "" {
		t.Errorf("the plan says of the charge %q, want nothing", got)
	}
	if res, err := undo.Run(ctx, store, "t", acts); err == nil || len(res.Undone) != 0 {
		t.Errorf("Run undid %v (%v), want it to stop at the seat", res.Undone, err)
	}
	if res, err := undo.Run(ctx, store, "t", acts, undo.Skip("seat#0")); err != nil || !slices.Equal(res.Undone, []string{"charge#0"}) {
		t.Errorf("without the seat Run undid %v (%v), want the charge", res.Undone, err)
	}
}

func TestAPlanSaysThatAnUndoRunWasCancelled(t *testing.T) {
	ctx := context.Background()
	store, acts := twoCharges(t, &book{})
	if _, err := undo.Run(ctx, store, "t", acts); err == nil {
		t.Fatal("setting: the undo of the seat worked")
	}
	plan, err := undo.Plan(ctx, store, "t", acts)
	if err != nil || plan.Effects[0].Stuck != "" {
		t.Fatalf("one that only failed is tried again: %+v, %v", plan, err)
	}
	if err := cancelRun(ctx, store, plan.Effects[0].Undo.ID); err != nil {
		t.Fatal(err)
	}
	stuckAt(t, store, acts, "was cancelled")
}

// Another version of this package began the undo run, with a call that this one lacks.
func TestAPlanSaysThatAnUndoRunStoppedAsChanged(t *testing.T) {
	ctx := context.Background()
	store, acts := twoCharges(t, &book{})
	plan, err := undo.Plan(ctx, store, "t", acts)
	if err != nil {
		t.Fatal(err)
	}
	id := plan.Effects[0].Undo.ID
	go1 := workflow.NewSignal[string]("go")
	type input struct {
		Action string         `json:"action"`
		Run    workflow.RunID `json:"run"`
		Effect string         `json:"effect"`
	}
	other := workflow.Define(undo.FlowName, func(ctx workflow.Ctx, _ input) (bool, error) {
		_, err := workflow.Wait(ctx, "first", go1)
		return true, err
	}, workflow.Accepts(go1))
	in := input{Action: "seat", Run: "t", Effect: strings.TrimPrefix(string(id), "t/")}
	if _, err := workflow.RunInline(ctx, other, in, workflow.Store(store), workflow.RunIDOf(id)); !errors.Is(err, workflow.ErrWaiting) {
		t.Fatalf("setting: %v", err)
	}
	if _, err := undo.Run(ctx, store, "t", acts); !errors.Is(err, workflow.ErrChanged) {
		t.Fatalf("setting: %v", err)
	}
	if v, err := store.View(ctx, id); err != nil || v.Status != journal.RunChanged {
		t.Fatalf("setting: the undo run is %s (%v)", v.Status, err)
	}
	stuckAt(t, store, acts, "stopped as changed")
}
