package undo

import (
	"context"
	"errors"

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
}

// Plan makes the plan Run makes for the same arguments and undoes nothing. It returns the
// refusal Run would return, so ErrNotStopped for a run that waits: what such a run
// and those below it did so far is in journal.Standings.
func Plan(ctx context.Context, store journal.InlineStore, target workflow.RunID, actions []Action, opts ...Option) (Preview, error) {
	p, _, err := prepare(ctx, store, target, actions, opts)
	if err != nil {
		return Preview{}, err
	}
	out := Preview{Effects: make([]PlannedEffect, 0, len(p.effects)), Passed: p.passed, GivenBack: p.givenBack, Mark: p.mark()}
	for _, e := range p.effects {
		done, err := isUndone(ctx, store, e)
		if err != nil {
			return Preview{}, err
		}
		out.Effects = append(out.Effects, PlannedEffect{Key: e.Path, Action: e.Action, Undo: e.undoRun(), Undone: done})
	}
	return out, nil
}

// isUndone reports whether the undo run of the effect is there and done.
func isUndone(ctx context.Context, store journal.InlineStore, e effect) (bool, error) {
	v, err := store.View(ctx, undoRunID(e))
	if errors.Is(err, journal.ErrNotFound) {
		return false, nil
	}
	return err == nil && v.Status == journal.RunDone, err
}
