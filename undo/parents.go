package undo

import (
	"errors"
	"fmt"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// parentAllows refuses a child run while a run above it has not stopped, since
// it may still compensate the Call that leads down to it, and one that a
// compensating call started. It returns the topmost run. Every ancestor is
// stamped with the plan, so one that moves stops the undo too.
func parentAllows(read journal.ReadRun, v journal.View, at stamps) (journal.RunID, error) {
	cur := v
	for cur.Parent != nil {
		pv, err := read(cur.Parent.Run)
		if errors.Is(err, journal.ErrNotFound) {
			return "", &NotCoveredError{msg: fmt.Sprintf("run %s is under run %s, which is no longer kept: its compensations cannot be told", v.Run, cur.Parent.Run)}
		}
		if err != nil {
			return "", err
		}
		if err := linkAllows(v.Run, cur.Run, pv); err != nil {
			return "", err
		}
		at[pv.Run] = stampOf(pv)
		cur = pv
	}
	return cur.Run, nil
}

// linkAllows checks the link from pv down to its child run child, on the
// way to target.
func linkAllows(target, child journal.RunID, pv journal.View) error {
	if !pv.Status.Stopped() {
		return fmt.Errorf("%w: run %s is under run %s, which is %s and may still compensate it; undo once it stopped", workflow.ErrMisuse, target, pv.Run, pv.Status)
	}
	linked, pruned := false, false
	check := func(links []journal.ChildLink, recs []journal.Record) error {
		for _, l := range links {
			if l.Run != child {
				continue
			}
			linked = true
			for _, r := range recs {
				if r.Key == l.Record && r.Compensates != "" {
					return fmt.Errorf("%w: run %s is under a compensation run %s made at %s: it is never undone", workflow.ErrMisuse, target, pv.Run, r.Key)
				}
			}
		}
		return nil
	}
	for _, s := range pv.Past {
		pruned = pruned || s.Pruned != nil && s.Pruned.Children > 0
		if err := check(s.Children, s.Records); err != nil {
			return err
		}
	}
	if err := check(pv.Children, pv.Records); err != nil {
		return err
	}
	if !linked && pruned {
		return &NotCoveredError{msg: fmt.Sprintf("run %s is under run %s, whose generation that started it was pruned: its compensations cannot be told", target, pv.Run)}
	}
	return nil
}
