package undo

import (
	"errors"
	"fmt"
	"strings"

	"github.com/ubgo/workflow"
)

// ErrNotCovered means that the run has effects that undo cannot cover: a finished Do with
// no undo action passed, a Do that may have happened with an unknown result, a body that
// did or may have done its work outside any saved call, a compensation whose outcome is
// unknown, or a generation that retention pruned. Nothing was undone. The error is a
// *NotCoveredError.
var ErrNotCovered = errors.New("undo: effects not covered")

// ErrNotStopped means that a run was at work, so nobody can say yet what there is to undo:
// the run itself, one below it, or one above it that may still give back what it did. It is
// also the answer when one of them went on while Run undid it, and then a part may be undone
// (Result.Undone). It is no mistake in the program: wait until the runs have stopped, and
// call Run again, which undoes only what is not undone yet. A run that waits for a signal
// does not stop by itself. The error names the run. It matches workflow.ErrMisuse too.
var ErrNotStopped = fmt.Errorf("%w: undo: a run has not stopped", workflow.ErrMisuse)

// NotCoveredError is why undo refused. It matches ErrNotCovered. What undo knows of the rest
// of the run is in the Preview that Plan returns beside it.
type NotCoveredError struct {
	// Keys are the names Skip takes, one for each effect not covered, sorted;
	// none when no Skip passes over the reason.
	Keys []string

	msg     string
	missing []error // each a journal.MissingKeyError
}

// Error implements error.
func (e *NotCoveredError) Error() string { return ErrNotCovered.Error() + ": " + e.msg }

// Unwrap makes the error match ErrNotCovered, and a *journal.MissingKeyError for each key or
// codec that this host lacks to open a payload: another host may have it, and undo it there.
func (e *NotCoveredError) Unwrap() []error { return append([]error{ErrNotCovered}, e.missing...) }

// notCoveredError is the error for what is not covered, and for the keys that are missing.
func notCoveredError(all []NotCovered, missing []error) error {
	e := &NotCoveredError{missing: missing}
	var each []string
	for _, n := range all {
		e.Keys = append(e.Keys, n.Key)
		each = append(each, n.Key+" ("+n.Why+")")
	}
	e.msg = strings.Join(each, "; ")
	return e
}

// byHand is the way out of a refusal that no undo action can settle: each reason ends
// with what to do about it.
const byHand = "look at the provider, give back by hand what still stands, and then pass its name to undo.Skip"

// onlyTheRest is byHand for what may be one thing with an effect that has a name of its own.
const onlyTheRest = "give back by hand only what is none of that, and then pass the name of this generation to undo.Skip. " +
	"If you gave that back by hand too, pass its name as well, or it is given back twice"

// undoneBefore is the way out of a refusal of an effect that undo gave back before.
const undoneBefore = "undo gave this one back already, so give back nothing for it, and pass its name to undo.Skip"
