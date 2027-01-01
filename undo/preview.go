package undo

import (
	"context"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// Preview is what Run would do, as Plan returns it.
type Preview struct {
	Effects   []PlannedEffect `json:"effects"`             // in the order they would be undone
	Passed    []string        `json:"passed,omitempty"`    // as Result.Passed
	GivenBack []GivenBack     `json:"givenBack,omitempty"` // as Result.GivenBack
	Mark      string          `json:"mark"`                // stands for the plan: give it to Run as Seen, and Run undoes nothing else
}

// PlannedEffect is one effect Run would undo, or find undone already.
type PlannedEffect struct {
	Key    string          `json:"key"`    // its name, as Result.Undone and Skip have it
	Action string          `json:"action"` // the name of the action that made it
	Undo   workflow.RunRef `json:"undo"`   // its undo run, whether or not it exists yet
	Undone bool            `json:"undone"` // it was undone by an earlier Run, and this one would pass it by
	// Stuck says why Run stops at this effect, which leaves those after it as they are, and
	// what to do: its undo run was cancelled, or stopped as changed, before it gave the
	// effect back. "" when it did not.
	Stuck string `json:"stuck,omitempty"`
}

// Plan makes the plan Run makes for the same arguments and undoes nothing. It returns the
// refusal Run would return, so ErrNotStopped for a run that waits: what such a run
// and those below it did so far is in journal.Standings.
//
// For a run that has stopped, Plan is the one answer to "what of it still stands": Undone says
// what an earlier Run gave back. journal.Standings, the run's own error, the plan of a reset
// and the pages of package admin do not know of it, and tell of such an effect as standing.
func Plan(ctx context.Context, store journal.InlineStore, target workflow.RunID, actions []Action, opts ...Option) (Preview, error) {
	p, _, err := prepare(ctx, store, target, actions, opts)
	if err != nil {
		return Preview{}, err
	}
	out := Preview{Effects: make([]PlannedEffect, 0, len(p.effects)), Passed: p.passed, GivenBack: p.givenBack, Mark: p.mark()}
	read := func(run journal.RunID) (journal.View, error) { return store.View(ctx, run) }
	for _, e := range p.effects {
		run, err := readUndoRun(read, undoRunID(e))
		if err != nil {
			return Preview{}, err
		}
		out.Effects = append(out.Effects, PlannedEffect{Key: e.Path, Action: e.Action, Undo: e.undoRun(), Undone: run.undone, Stuck: run.stuck()})
	}
	return out, nil
}
