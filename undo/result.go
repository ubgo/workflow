package undo

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"

	workflow "github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// ErrNotCovered: the run has effects undo cannot cover: a finished Do with no
// undo action passed, a Do that may have happened with an unknown result, a
// body that did or may have done its work outside any saved call, a
// compensation whose outcome is unknown, a success whose key cannot be told, or
// a generation retention pruned. Nothing was undone. The error is a
// *NotCoveredError.
var ErrNotCovered = errors.New("undo: effects not covered")

// NotCoveredError is why undo refused. It matches ErrNotCovered.
type NotCoveredError struct {
	// Keys are the names Skip takes, one for each effect not covered, sorted;
	// none when no Skip passes over the reason.
	Keys []string

	msg string
}

// Error implements error.
func (e *NotCoveredError) Error() string { return ErrNotCovered.Error() + ": " + e.msg }

// Unwrap makes the error match ErrNotCovered.
func (e *NotCoveredError) Unwrap() error { return ErrNotCovered }

// notCovered is the error for problems, the reason of each by its name.
func notCovered(problems map[string]string) error {
	e := &NotCoveredError{Keys: slices.Sorted(maps.Keys(problems))}
	var each []string
	for _, k := range e.Keys {
		each = append(each, k+" ("+problems[k]+")")
	}
	e.msg = strings.Join(each, "; ") + "; pass an undo for each, or undo.Skip(keys...) for those dealt with by hand"
	return e
}

// Result lists the effects that stand undone, in the order Run reached them:
// those this call undid and those an earlier call had undone already.
type Result struct {
	Undone []string `json:"undone"`

	// Runs is the undo run of each effect in Undone, in the same order.
	Runs []workflow.RunRef `json:"runs,omitempty"`

	// Passed names every Run whose work stands or may stand, in the target and
	// its children: a Run has no undo, so undo passes over it. Those marked
	// ReadOnly or NoEffect, those a done compensation undid and those Skip
	// names are not in it.
	Passed []string `json:"passed,omitempty"`
}

// UndoPlan is what Run would do.
type UndoPlan struct {
	Effects []PlannedEffect `json:"effects"`          // in the order they would be undone
	Passed  []string        `json:"passed,omitempty"` // as Result.Passed
}

// PlannedEffect is one effect Run would undo, or find undone already.
type PlannedEffect struct {
	Key    string          `json:"key"` // its name, as Result.Undone and Skip have it
	Action string          `json:"action"`
	Undo   workflow.RunRef `json:"undo"` // its undo run, whether or not it exists yet
}

// Plan makes the plan Run makes for the same arguments and undoes nothing. It
// returns the refusal Run would return.
func Plan(ctx context.Context, store journal.InlineStore, target workflow.RunID, actions []Action, opts ...Option) (UndoPlan, error) {
	p, _, err := prepare(ctx, store, target, actions, opts)
	if err != nil {
		return UndoPlan{}, err
	}
	out := UndoPlan{Effects: make([]PlannedEffect, 0, len(p.steps)), Passed: p.passed}
	for _, s := range p.steps {
		out.Effects = append(out.Effects, PlannedEffect{Key: s.Path, Action: s.Action, Undo: s.undoRun()})
	}
	return out, nil
}

// undoRun names the run that undoes the step's effect.
func (s step) undoRun() workflow.RunRef { return workflow.RunRef{Flow: FlowName, ID: stepRunID(s)} }
