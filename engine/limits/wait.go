package limits

import (
	"context"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/internal/lookup"
	"github.com/ubgo/workflow/journal"
)

// Wait is what a queued run waits for at a full limit, and who holds it.
type Wait struct {
	Key     string // "": the run waits for no limit
	Max     backend.Limit
	Held    int      // how many runs hold a slot
	Holders []Holder // the first of them by run id, ten at most
}

// Holder is a run that holds a slot of the key.
type Holder struct {
	Ref    workflow.RunRef
	Status workflow.RunStatus
	Child  string // the key of the child it waits for, or of the Spawn whose children; "" for none
	// Ancestor: it is the parent of the run that asks, or a parent above that,
	// and waits, with no time limit, for nothing but the child on the way down to
	// it. A slot it keeps while it waits is not free before that child ends.
	Ancestor bool
}

// Forever reports whether only runs that wait for this very run hold the key:
// the wait does not end by itself. No holder at all (a limit of 0), holders not
// named here, or a slot that HeldOutside counts make it false.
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

// WaitOf says which full limit a queued run waits for and who holds it; the
// zero Wait when it waits for none. It needs
// backend.CapLimits.
func WaitOf(ctx context.Context, be backend.Backend, ref workflow.RunRef) (Wait, error) {
	row, err := lookup.Run(ctx, be, ref)
	if err != nil {
		return Wait{}, err
	}
	lim, ok := be.(backend.Limiter)
	if !ok || !backend.Has(be, backend.CapLimits) {
		return Wait{}, backend.Unsupported(backend.CapLimits)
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
