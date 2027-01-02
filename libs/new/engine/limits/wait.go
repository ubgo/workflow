package limits

import (
	"context"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/internal/lookup"
	"github.com/ubgo/workflow/journal"
)

// Wait says which full limit a queued run waits for, and which runs use it.
type Wait struct {
	Key     string        // the limit key; "": the run waits for no limit
	Max     backend.Limit // how many runs may use it at once
	Held    int           // how many runs use it now
	Holders []Holder      // the first ten of them, by run id
}

// Holder is a run that uses a slot of the limit.
type Holder struct {
	Ref    workflow.RunRef    // the run
	Status workflow.RunStatus // where it is now
	// Child is the key of the child it waits for, or of the Spawn whose children
	// it waits for; "" for none.
	Child string
	// Ancestor is true for the parent of the queued run, or a parent above it,
	// that waits for nothing else than that child, with no time limit. The slot it
	// uses is not free before the child has ended.
	Ancestor bool
}

// Forever reports whether the wait can never end: only runs that themselves wait
// for this very run use the limit. It happens when a parent keeps its slot while
// it waits for a child that needs one of the same limit; give that limit
// ReleaseWhileWaiting, or cancel the parent. It is false when somebody else may
// free a slot: a maximum of 0, holders beyond the ones named here, or slots that
// HeldOutside counts.
func (w Wait) Forever() bool {
	for _, h := range w.Holders {
		if !h.Ancestor {
			return false
		}
	}
	n, capped := w.Max.N()
	return len(w.Holders) > 0 && w.Held == len(w.Holders) && capped && w.Held >= n
}

// namedHolders is how many holders a Wait names.
const namedHolders = 10

// WaitOf says why a queued run does not start: the full limit it waits for and
// the runs that use it. It returns the zero Wait when the run waits for no
// limit. The errors are ErrNotFound when there is no such run, ErrMisuse for a
// ref with neither an id nor a flow and key, and ErrUnsupported when the backend
// has no limits (backend.CapLimits).
func WaitOf(ctx context.Context, be backend.Backend, ref workflow.RunRef) (Wait, error) {
	row, err := lookup.Run(ctx, be, ref)
	if err != nil {
		return Wait{}, err
	}
	lim, err := backend.As[backend.Limiter](be, backend.CapLimits)
	if err != nil {
		return Wait{}, err
	}
	if row.FullKey == "" {
		return Wait{}, nil
	}
	w := Wait{Key: row.FullKey}
	if _, w.Max, err = lim.Holding(ctx, w.Key); err != nil {
		return Wait{}, err
	}
	rows, held, err := lim.Holders(ctx, w.Key, namedHolders)
	if err != nil {
		return Wait{}, err
	}
	w.Held = held
	above, err := waitingAbove(ctx, be, row, rows)
	if err != nil {
		return Wait{}, err
	}
	for _, r := range rows {
		w.Holders = append(w.Holders, Holder{Ref: workflow.RunRef{Flow: r.Flow, ID: r.ID}, Status: r.Status, Child: childOf(r), Ancestor: above[r.ID]})
	}
	return w, nil
}

// childOf is the key of the child a parked run waits for, or of the Spawn whose
// children it waits for; "" for none.
func childOf(r backend.RunRow) string {
	if r.Status != journal.RunWaiting {
		return ""
	}
	for _, w := range r.Waits {
		if w.Child != "" {
			return w.Child
		}
		if spawn, ok := journal.AddressOf(w.Signal); ok {
			return spawn.Key
		}
	}
	return ""
}

// waitsOnlyFor reports whether a parked run waits for this child, or for the
// group it is in, and for nothing else that could wake it.
func waitsOnlyFor(up, child backend.RunRow) bool {
	for _, w := range up.Waits {
		at, group := journal.AddressOf(w.Signal)
		if !w.Until.IsZero() || !(w.Child != "" && w.Child == child.Key || group && child.Parent.Answers(at)) {
			return false
		}
	}
	return up.Status == journal.RunWaiting && len(up.Waits) > 0
}

// waitingAbove are the parents above the run that wait, each for the child on
// the way down to it. The walk ends at the first that does not, and it is made
// only when a holder waits for a child at all.
func waitingAbove(ctx context.Context, be backend.Backend, row backend.RunRow, holders []backend.RunRow) (map[workflow.RunID]bool, error) {
	above := map[workflow.RunID]bool{}
	waits := false
	for _, h := range holders {
		waits = waits || childOf(h) != ""
	}
	for waits && row.Parent != nil && !row.Parent.Detached {
		up, err := be.Get(ctx, workflow.RunRef{ID: row.Parent.Run})
		if err != nil {
			return nil, err
		}
		if !waitsOnlyFor(up, row) {
			break
		}
		above[up.ID] = true
		row = up
	}
	return above, nil
}
