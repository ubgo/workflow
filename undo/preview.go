package undo

import (
	"context"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// Preview is what Run would do, as Plan returns it.
type Preview struct {
	Effects []PlannedEffect `json:"effects"`          // in the order they would be undone
	Passed  []string        `json:"passed,omitempty"` // as Result.Passed
}

// PlannedEffect is one effect Run would undo, or find undone already.
type PlannedEffect struct {
	Key    string          `json:"key"`    // its name, as Result.Undone and Skip have it
	Action string          `json:"action"` // the name of the action that made it
	Undo   workflow.RunRef `json:"undo"`   // its undo run, whether or not it exists yet
}

// Plan makes the plan Run makes for the same arguments and undoes nothing. It
// returns the refusal Run would return.
func Plan(ctx context.Context, store journal.InlineStore, target workflow.RunID, actions []Action, opts ...Option) (Preview, error) {
	p, _, err := prepare(ctx, store, target, actions, opts)
	if err != nil {
		return Preview{}, err
	}
	out := Preview{Effects: make([]PlannedEffect, 0, len(p.effects)), Passed: p.passed}
	for _, e := range p.effects {
		out.Effects = append(out.Effects, PlannedEffect{Key: e.Path, Action: e.Action, Undo: e.undoRun()})
	}
	return out, nil
}
