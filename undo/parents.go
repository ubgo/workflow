package undo

import (
	"errors"
	"fmt"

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
		parent, err := read(current.Parent.Run)
		if errors.Is(err, journal.ErrNotFound) {
			return "", &NotCoveredError{msg: fmt.Sprintf("run %s is under run %s, which is no longer kept: its compensations cannot be told", v.Run, current.Parent.Run)}
		}
		if err != nil {
			return "", err
		}
		if err := checkParentLink(v.Run, current.Run, parent); err != nil {
			return "", err
		}
		digests[parent.Run] = digestOf(parent)
		current = parent
	}
	return current.Run, nil
}

// checkParentLink checks the link from parent down to child, on the way to
// target.
func checkParentLink(target, child journal.RunID, parent journal.View) error {
	if !parent.Status.Stopped() {
		return fmt.Errorf("%w: run %s is under run %s, which is %s and may still compensate it; undo once it stopped", workflow.ErrMisuse, target, parent.Run, parent.Status)
	}
	linked, pruned := false, false
	check := func(links []journal.ChildLink, records []journal.Record) error {
		for _, l := range links {
			if l.Run != child {
				continue
			}
			linked = true
			for _, r := range records {
				if r.Key == l.Record && r.Compensates != "" {
					return fmt.Errorf("%w: run %s is under a compensation run %s made at %s: it is never undone", workflow.ErrMisuse, target, parent.Run, r.Key)
				}
			}
		}
		return nil
	}
	for _, s := range parent.Past {
		pruned = pruned || s.Pruned != nil && s.Pruned.Children > 0
		if err := check(s.Children, s.Records); err != nil {
			return err
		}
	}
	if err := check(parent.Children, parent.Records); err != nil {
		return err
	}
	if !linked && pruned {
		return &NotCoveredError{msg: fmt.Sprintf("run %s is under run %s, whose generation that started it was pruned: its compensations cannot be told", target, parent.Run)}
	}
	return nil
}
