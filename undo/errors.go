package undo

import (
	"errors"
	"maps"
	"slices"
	"strings"
)

// ErrNotCovered means that the run has effects that undo cannot cover: a finished Do with
// no undo action passed, a Do that may have happened with an unknown result, a body that
// did or may have done its work outside any saved call, a compensation whose outcome is
// unknown, or a generation that retention pruned. Nothing was undone. The error is a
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
	e.msg = strings.Join(each, "; ")
	return e
}

// byHand is the way out of a refusal that no undo action can settle: each reason ends
// with what to do about it.
const byHand = "look at the provider, give back by hand what still stands, and then pass its name to undo.Skip"
