package undo

import (
	"errors"
	"fmt"
	"slices"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// checkParents refuses a child run while a run above it has not stopped, since
// it may still compensate the Call that leads down to it, and one that a
// compensating call started. It returns the topmost run, and puts every ancestor
// in digests, so one that moves stops the undo too.
func checkParents(read journal.ReadRun, v journal.View, digests runDigests) (journal.RunID, error) {
	current := v
	for current.Parent != nil {
		parent, err := current.Above(read)
		if errors.Is(err, journal.ErrNotFound) {
			return "", &NotCoveredError{msg: fmt.Sprintf("run %s is under run %s, which is no longer kept: its compensations cannot be told", v.Run, current.Parent.Run)}
		}
		if err != nil {
			return "", err
		}
		if err := checkParentLink(v.Run, current.Run, parent); err != nil {
			return "", err
		}
		if err := checkNoUndo(v.Run, parent); err != nil {
			return "", err
		}
		digests[parent.Run] = digestOf(parent)
		current = parent
	}
	return current.Run, nil
}

// checkNoUndo refuses target when v, it or a run above it, is the undo of an effect of
// another run: what gives something back is never undone.
func checkNoUndo(target journal.RunID, v journal.View) error {
	if v.UndoOf == "" {
		return nil
	}
	return fmt.Errorf("%w: run %s gives back what run %s did, so it is never undone: to do that work again, start a new run", workflow.ErrMisuse, target, v.UndoOf)
}

// checkParentLink checks the link from parent down to child, on the way to
// target.
func checkParentLink(target, child journal.RunID, parent journal.View) error {
	if !parent.Status.Stopped() {
		return fmt.Errorf("%w: run %s is under run %s, which is %s and may still compensate it; undo once it stopped", ErrNotStopped, target, parent.Run, parent.Status)
	}
	undoes, linked := parent.Compensating()[child]
	if undoes {
		return fmt.Errorf("%w: run %s is under a compensation run %s made: it is never undone", workflow.ErrMisuse, target, parent.Run)
	}
	if linked {
		return nil
	}
	why := "has no call that started it"
	if slices.ContainsFunc(parent.Past, func(s journal.Stretch) bool { return s.Pruned != nil && s.Pruned.Children > 0 }) {
		why = "had its generation that started it pruned"
	}
	return &NotCoveredError{msg: fmt.Sprintf("run %s is under run %s, which %s: its compensations cannot be told", target, parent.Run, why)}
}
