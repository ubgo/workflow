package undo_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// A charge got no answer, and then the order was cancelled. No reset takes a cancelled run, so
// the refusal of undo may not tell a person to reset it.
func TestTheWayOutOfACancelledRunIsNoReset(t *testing.T) {
	order := ended("order", did("order", "charge", "?", 1))
	order.Status = journal.RunCancelled
	read := func(journal.RunID) (journal.View, error) { return journal.View{}, journal.ErrNotFound }
	if _, err := journal.PlanReset(order, journal.ResetRequest{From: "charge#0"}, read); !errors.Is(err, journal.ErrRunEnded) {
		t.Fatalf("setting: a reset of a cancelled run is not refused: %v", err)
	}
	store := views{runs: map[journal.RunID]journal.View{"order": order}}
	_, err := undo.Plan(context.Background(), store, "order", actions(t, act{name: "charge", keyed: true, book: &book{}}))
	if !errors.Is(err, undo.ErrNotCovered) || !strings.Contains(err.Error(), "charge#0") {
		t.Fatalf("setting: undo does not ask about the charge: %v", err)
	}
	if strings.Contains(err.Error(), "reset the run from there") {
		t.Errorf("undo says to reset a run that no reset takes: %v", err)
	}
}
