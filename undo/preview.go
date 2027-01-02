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
	// Skipped is as Result.Skipped. Beside an error, a name of Skip that is not here settled
	// nothing that was found: look whether it is mistyped.
	Skipped []Skipped `json:"skipped,omitempty"`
	// NotCovered is what undo cannot cover, each with the reason. Nobody knows here what of it
	// stands. Empty unless Plan returned a NotCoveredError with Keys, or a NotOpenedError.
	NotCovered []NotCovered `json:"notCovered,omitempty"`
	Mark       string       `json:"mark"` // stands for the plan: give it to Run as Seen, and Run undoes nothing else
}

// NotCovered is one thing that the run did, or may have done, and that undo cannot cover.
type NotCovered struct {
	Key string `json:"key"` // its name, as Skip takes it and NotCoveredError.Keys has it
	// Action is the name of the action that did it, "" for a body, a generation and a child
	// run.
	Action string `json:"action,omitempty"`
	Why    string `json:"why"` // the reason, and what to do about it
}

// PlannedEffect is one effect Run would undo, or find undone already.
type PlannedEffect struct {
	Key    string          `json:"key"`    // its name, as Result.Undone and Skip have it
	Action string          `json:"action"` // the name of the action that made it
	Undo   workflow.RunRef `json:"undo"`   // its undo run, whether or not it exists yet
	// Undone says that an earlier Run undid it, and this one would pass it by. It is false
	// also when another run of yours gave it back. Undo does not know of that and calls the
	// action's Undo, which has to ask what is left. So false does not say that money will move.
	Undone bool `json:"undone"`
	// Began says that an undo of it began, and nobody knows whether it gave the effect back: its
	// answer was lost, or it is still at work. Do not show such a payment as one that stands, and
	// do not give it back by hand. Call Run, which asks again under the same key, or do what
	// Stuck says. It is false when nobody tried, and when the other side said a clear no.
	Began bool `json:"began,omitempty"`
	// Stuck says why Run stops at this effect, which leaves those after it as they are, and
	// what to do: its undo run was cancelled, or stopped as changed, before it gave the
	// effect back. "" when it did not.
	Stuck string `json:"stuck,omitempty"`
}

// Plan makes the plan Run makes for the same arguments and undoes nothing. It returns the
// refusal Run would return, so ErrNotStopped for a run that waits: what such a run
// and those below it did so far is in journal.Standings.
//
// With ErrNotCovered or ErrNotOpened the Preview holds all that is known beside what is not
// covered, and NotCovered names that. So a page shows both, and needs no Skip for it, also
// after an undo that was run with Skip: never fall back to journal.Standings there, which has
// what Run gave back as standing. Run undoes none of it before each of NotCovered has its
// action or is named in Skip. With any other error the Preview is empty, and so it is with a
// NotCoveredError without Keys: what a run above the target did is not kept, so nobody can tell
// what is back. An empty Preview beside an error never says that there is nothing to undo.
//
// For a run that has stopped, Plan is the one answer to "what of it still stands": Undone says
// what an earlier Run gave back, and Began what it may have. journal.Standings, the plan of a
// reset and the pages of package admin say at most that an undo began, and the run's own error
// not even that.
func Plan(ctx context.Context, store journal.InlineStore, target workflow.RunID, actions []Action, opts ...Option) (Preview, error) {
	p, _, err := prepare(ctx, store, target, actions, opts)
	if err != nil && len(p.notCovered) == 0 {
		return Preview{}, err
	}
	notCovered := err
	out := Preview{
		Effects:    make([]PlannedEffect, 0, len(p.effects)),
		Passed:     p.passed,
		GivenBack:  p.givenBack,
		Skipped:    p.skipped,
		NotCovered: p.notCovered,
		Mark:       p.mark(),
	}
	read := func(run journal.RunID) (journal.View, error) { return store.View(ctx, run) }
	for _, e := range p.effects {
		run, err := readUndoRun(read, undoRunID(e))
		if err != nil {
			return Preview{}, err
		}
		out.Effects = append(out.Effects, PlannedEffect{
			Key:    e.Path,
			Action: e.Action,
			Undo:   e.undoRun(),
			Undone: run.undone,
			Began:  run.began && !run.undone,
			Stuck:  run.stuck(),
		})
	}
	return out, notCovered
}
