package undo_test

import (
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/undo"
)

// shipping is an order that ships n parcels, pays and takes the money back, and ships n more.
// No parcel gets an answer, and before each the flow looks at something, without a key.
func shipping(t *testing.T, n int) (store journal.InlineStore, ship act) {
	t.Helper()
	store = memory.New().Inline()
	ship = act{name: "ship", keyed: true, book: &book{}, fail: func(string) error { return errors.New("no answer") }}
	pay, back := act{name: "pay", keyed: true, book: &book{}}, act{name: "back", keyed: true}
	fl := workflow.Define("order", func(ctx workflow.Ctx, _ string) (string, error) {
		parcels := func(from int) {
			for i := range n {
				_, _ = workflow.Do(ctx, "look", readOnly{}, strconv.Itoa(from+i))
				_, _ = workflow.Do(ctx, "ship", ship, strconv.Itoa(from+i))
			}
		}
		parcels(0)
		if _, err := workflow.Do(ctx, "pay", pay, "10"); err != nil {
			return "", err
		}
		paid, _ := workflow.LastCall(ctx)
		if _, err := workflow.Do(workflow.Compensating(ctx, paid), "back", back, "10"); err != nil {
			return "", err
		}
		parcels(n)
		return "", nil
	})
	if _, err := workflow.RunInline(t.Context(), fl, "", workflow.Store(store), workflow.RunIDOf("order-1")); err != nil {
		t.Fatal(err)
	}
	return store, ship
}

// The run takes a reset from a parcel after the refund, and from none before it, since the
// order would pay again. The plan says so of each.
func TestEachUnknownCallHasItsOwnWayOut(t *testing.T) {
	store, ship := shipping(t, 3)
	plan, err := undo.Plan(t.Context(), store, "order-1", actions(t, ship))
	if !errors.Is(err, undo.ErrNotCovered) || len(plan.NotCovered) != 6 {
		t.Fatalf("the plan says %v; want the six parcels refused", err)
	}
	for _, e := range plan.NotCovered {
		place, err := strconv.Atoi(strings.TrimPrefix(e.Key, "ship#"))
		if err != nil {
			t.Fatal(err)
		}
		if got := strings.Contains(e.Why, "reset the run from there"); got != (place >= 3) {
			t.Errorf("%s: names a reset: %v, want %v: %s", e.Key, got, place >= 3, e.Why)
		}
	}
}

// A plan reads the whole run for a reset, so asked for each of these calls it took minutes.
func TestThousandsOfUnknownCallsArePlannedSoon(t *testing.T) {
	store, ship := shipping(t, 500)
	began := time.Now()
	_, err := undo.Plan(t.Context(), store, "order-1", actions(t, ship))
	if !errors.Is(err, undo.ErrNotCovered) {
		t.Fatalf("the plan says %v, want ErrNotCovered", err)
	}
	if took := time.Since(began); took > time.Minute {
		t.Errorf("the plan took %v", took)
	}
}
