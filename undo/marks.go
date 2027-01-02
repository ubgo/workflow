package undo

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// markRuns tells each run that an undo touches that it began, so a reset or a resume of it
// does not build on what is given back: the target with all below it, and at their calls
// each run with an effect and every run above one.
func markRuns(ctx context.Context, store journal.InlineStore, target journal.RunID, effects []effect) error {
	if len(effects) == 0 {
		return nil
	}
	read := readOnce(ctx, store)
	marks, err := marksFor(read, target, effects)
	if err != nil {
		return err
	}
	runs, err := topFirst(read, slices.Sorted(maps.Keys(marks)))
	if err != nil {
		return err
	}
	for _, run := range runs {
		b, err := store.Begin(ctx, journal.BeginRequest{Run: run, Operator: true, Undone: marks[run]})
		switch {
		case errors.Is(err, journal.ErrLeaseLost):
			return fmt.Errorf("%w: run %s went on before its undo began: %w", ErrNotStopped, run, err)
		case err != nil:
			return err
		case b.Lease != journal.Lease{}:
			_, err := store.Settle(ctx, b.Lease, journal.Settlement{Run: run, Abandon: true})
			return errors.Join(fmt.Errorf("%w: this store does not know journal.BeginRequest.Undone: without the mark a reset could build on what is given back", workflow.ErrMisuse), err)
		}
	}
	return nil
}

// marksFor are the marks of an undo of target that gives these effects back.
func marksFor(read journal.ReadRun, target journal.RunID, effects []effect) (map[journal.RunID]*journal.UndoMark, error) {
	marks := map[journal.RunID]*journal.UndoMark{target: {Whole: true}}
	// add marks the call, and says whether it was not marked yet.
	add := func(run journal.RunID, call journal.UndoneCall) bool {
		m := marks[run]
		if m == nil {
			m = &journal.UndoMark{}
			marks[run] = m
		}
		if slices.Contains(m.Calls, call) {
			return false
		}
		m.Calls = append(m.Calls, call)
		return true
	}
	for _, e := range effects {
		add(e.Run, journal.UndoneCall{Identity: cmp.Or(e.Request, e.Key), Key: e.SentKey})
		v, err := read(e.Run)
		if err != nil {
			return nil, err
		}
		for v.Parent != nil && add(v.Parent.Run, journal.UndoneCall{Identity: v.Parent.Identity, Key: v.Key}) {
			key, identity := v.Key, v.Parent.Identity
			if v, err = v.Above(read); err != nil {
				return nil, err
			}
			if key != "" && key != journal.WithDecline(identity, v.Declines[identity]) {
				break // NextKey put another child in its place, so no run above builds on this one
			}
		}
	}
	return marks, nil
}

// isMarked reports whether an undo of v began that was to give back something of its child with
// that identity.
func isMarked(v journal.View, identity string) bool {
	names := func(m *journal.UndoMark) bool {
		return m != nil && slices.ContainsFunc(m.Calls, func(c journal.UndoneCall) bool { return c.Identity == identity })
	}
	return names(v.Undone) || slices.ContainsFunc(v.Attempts, func(a journal.AttemptEnd) bool { return names(a.Undone) })
}

// topFirst puts a run before those below it. The one at the top starts the others, so when
// somebody had the work go on meanwhile, the first mark is refused, and no run keeps one of
// an undo that gave nothing back.
func topFirst(read journal.ReadRun, runs []journal.RunID) ([]journal.RunID, error) {
	depth := map[journal.RunID]int{}
	for _, run := range runs {
		v, err := read(run)
		for err == nil && v.Parent != nil {
			depth[run]++
			v, err = v.Above(read)
		}
		if err != nil {
			return nil, err
		}
	}
	slices.SortStableFunc(runs, func(a, b journal.RunID) int { return depth[a] - depth[b] })
	return runs, nil
}
