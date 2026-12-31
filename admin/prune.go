package admin

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
)

// MaxPrune bounds how many runs one Prune may delete.
const MaxPrune = 10000

// Prune deletes up to n runs, at most MaxPrune, that are done or cancelled and
// ended before the time, with all they saved, and returns how many it deleted.
// It cannot be undone. It returns less than n when no more are left.
func (a *Admin) Prune(ctx context.Context, before time.Time, n int) (int, error) {
	if err := a.need(OpPrune); err != nil {
		return 0, err
	}
	if err := checkPrune(before, n); err != nil {
		return 0, err
	}
	return a.eng.Prune(ctx, before, n)
}

// checkPrune refuses a prune without a time, or with a count out of bounds.
func checkPrune(before time.Time, n int) error {
	if before.IsZero() || n <= 0 {
		return fmt.Errorf("%w: prune needs a time and a count", workflow.ErrMisuse)
	}
	if n > MaxPrune {
		return fmt.Errorf("%w: prune deletes at most %d runs a call", workflow.ErrMisuse, MaxPrune)
	}
	return nil
}

// MaxPruneCheck is the default bound on the runs a checked prune may find
// ended before its time: each one is checked against the caller, and the
// prune is refused above it (pick an earlier time). Runs that ended after
// the time are never read (backend.RunQuery.EndedBefore). WithPruneBound
// changes it.
const MaxPruneCheck = MaxPrune

// PruneMargin is how far in the past a checked prune's time must be, by the
// backend's clock (the one that stamps a run's end): a run that ends after
// the check ends later than that, so the engine's prune cannot reach a run
// the check did not see.
const PruneMargin = time.Minute

// errPruneHidden refuses a prune that would remove a run the caller may
// not see; it names none.
var errPruneHidden = errors.New("prune would remove runs you may not see: pick an earlier time, or ask someone who may see them")

// errPruneTooMany refuses a checked prune with more candidates than its
// bound.
var errPruneTooMany = errors.New("prune refused")

// pruneChecked is Prune for a caller keep scopes. The engine prunes by time
// and count, not by run, so the runs the engine may remove (done or
// cancelled, ended before the time: EndedBefore) are read first, and the
// prune is refused, naming none, when one is a run keep leaves out. A row
// the query should not have returned (no end time, or not before the time)
// means the backend broke the EndedBefore contract: the prune fails closed.
// A run with no end time is never a candidate and the engine never prunes
// one. A dry run counts the runs it may remove (up to n) and removes
// nothing. The time must be at least PruneMargin before the backend's
// clock.
func (a *Admin) pruneChecked(ctx context.Context, before time.Time, n int, dryRun bool, bound int, keep func(backend.RunRow) bool) (Bulk, error) {
	if err := a.need(OpPrune); err != nil {
		return Bulk{}, err
	}
	if err := checkPrune(before, n); err != nil {
		return Bulk{}, err
	}
	now, err := a.eng.Backend().Now(ctx)
	if err != nil {
		return Bulk{}, err
	}
	if before.After(now.Add(-PruneMargin)) {
		return Bulk{}, fmt.Errorf("%w: prune needs a time at least %s in the past", workflow.ErrMisuse, PruneMargin)
	}
	q := backend.RunQuery{Statuses: []workflow.RunStatus{workflow.StatusDone, workflow.StatusCancelled}, EndedBefore: before, Limit: MaxLimit}
	matched := 0
	for {
		p, err := a.eng.Query(ctx, q)
		if err != nil {
			return Bulk{}, err
		}
		for _, row := range p.Runs {
			if row.Ended.IsZero() || !row.Ended.Before(before) {
				return Bulk{}, fmt.Errorf("admin: the backend returned run %s outside RunQuery.EndedBefore; nothing pruned", row.ID)
			}
			if matched++; matched > bound {
				return Bulk{}, fmt.Errorf("%w: more than %d runs ended before this time: pick an earlier time", errPruneTooMany, bound)
			}
			if !keep(row) {
				return Bulk{}, errPruneHidden
			}
		}
		if p.Next == "" || len(p.Runs) == 0 {
			break
		}
		q.After = p.Next
	}
	if dryRun {
		return Bulk{Matched: min(matched, n), DryRun: true}, nil
	}
	pruned, err := a.eng.Prune(ctx, before, n)
	return Bulk{Matched: min(matched, n), Changed: pruned}, err
}
