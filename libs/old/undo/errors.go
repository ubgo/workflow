package undo

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/internal/hostkit"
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

	msg string
}

// Error implements error.
func (e *NotCoveredError) Error() string { return ErrNotCovered.Error() + ": " + e.msg }

// Unwrap makes the error match ErrNotCovered.
func (e *NotCoveredError) Unwrap() error { return ErrNotCovered }

// notCoveredError is the error for what is not covered.
func notCoveredError(all []NotCovered) error {
	e := &NotCoveredError{}
	var each []string
	for _, n := range all {
		e.Keys = append(e.Keys, n.Key)
		each = append(each, n.Key+" ("+n.Why+")")
	}
	e.msg = strings.Join(each, "; ")
	return e
}

// ErrNotOpened means that the codec of the store could not open the payloads of some effects
// now: its key service does not answer, or this host does not hold the key or the codec.
// Nothing was undone, and nobody has to give anything back by hand: call Run again later, or
// where the key is held. Only for a key that is gone for good give back by hand what still
// stands, and name it in Skip, which needs no key; then do not resume the run. The error is a *NotOpenedError.
var ErrNotOpened = errors.New("undo: payloads cannot be opened now")

// NotOpenedError names the effects behind ErrNotOpened. In it journal.Temporary finds an outage,
// and errors.As a *journal.MissingKeyError. There may be effects that undo cannot cover too:
// the Preview that Plan returns beside it names all of them.
type NotOpenedError struct {
	// Keys are the names Skip takes, one for each effect whose payloads stayed closed.
	Keys []string

	msg    string
	causes []error
}

// Error implements error.
func (e *NotOpenedError) Error() string {
	return ErrNotOpened.Error() + ", and nothing was undone: " + e.msg
}

// Unwrap makes the error match ErrNotOpened and what the codec said.
func (e *NotOpenedError) Unwrap() []error { return append([]error{ErrNotOpened}, e.causes...) }

// notOpenedError is the error for the locked effects. whys are the reasons by name.
func notOpenedError(locked []lockedEffect, whys map[string]NotCovered) error {
	e := &NotOpenedError{}
	var each []string
	for _, l := range locked {
		e.Keys = append(e.Keys, l.path)
		e.causes = append(e.causes, hostkit.Untold(l.err)) // a codec knows nothing of the money, whoever marked its error
		each = append(each, l.path+" ("+whys[l.path].Why+")")
	}
	slices.Sort(e.Keys)
	slices.Sort(each)
	e.msg = strings.Join(each, "; ")
	return e
}

// openLater is the way out of a payload that is closed now.
func (p *planner) openLater() string {
	return "give back nothing by hand for it yet, and call undo again later, or where the key is held. " +
		"Only when the key is gone for good: " + p.byHand()
}

// byHand is the way out of a refusal that no undo action can settle: each reason ends
// with what to do about it.
func (p *planner) byHand() string {
	return "look at the provider, give back by hand what still stands, and then pass its name to undo.Skip. " + p.notAgain()
}

// notAgain is what to leave alone after that: Skip marks nothing, so nobody stops a resume
// that builds on what a person gave back. A cancelled run takes neither a resume nor a reset.
func (p *planner) notAgain() string {
	if p.cancelled {
		return "To do the work after all, start a new run"
	}
	return "If you gave it back, do not resume this run: start a new one, or reset with NextKey"
}

// onlyTheRest is byHand for what may be one thing with an effect that has a name of its own.
func (p *planner) onlyTheRest() string {
	return "give back by hand only what is none of that, and then pass the name of this generation to undo.Skip. " +
		"If you gave that back by hand too, pass its name as well, or it is given back twice. " + p.notAgain()
}

// undoneBefore is the way out of a refusal of an effect that undo gave back before.
const undoneBefore = "undo gave this one back already, so give back nothing for it, and pass its name to undo.Skip"
