package engine

import (
	"context"
	"log/slog"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// LimitWait is what a queued run waits for at a full limit, and who holds it.
type LimitWait struct {
	Key     string // "": the run waits for no limit
	Max     backend.Limit
	Held    int           // how many runs hold a slot
	Holders []LimitHolder // the first of them by run id, ten at most
}

// LimitHolder is a run that holds a slot of the key.
type LimitHolder struct {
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
func (w LimitWait) Forever() bool {
	for _, h := range w.Holders {
		if !h.Ancestor {
			return false
		}
	}
	n, capped := w.Max.N()
	return len(w.Holders) > 0 && w.Held == len(w.Holders) && capped && w.Held >= n
}

// limitHolders is how many holders a LimitWait names.
const limitHolders = 10

// LimitWait says which full limit a queued run waits for and who holds it; the
// zero LimitWait when it waits for none. It needs CapLimits.
func (e *Engine) LimitWait(ctx context.Context, ref workflow.RunRef) (LimitWait, error) {
	row, err := e.find(ctx, ref)
	if err != nil {
		return LimitWait{}, err
	}
	return e.limitWait(ctx, row)
}

func (e *Engine) limitWait(ctx context.Context, row backend.RunRow) (LimitWait, error) {
	lim, ok := e.be.(backend.Limiter)
	if !ok || !e.Has(backend.CapLimits) {
		return LimitWait{}, backend.Unsupported(backend.CapLimits)
	}
	if row.FullKey == "" {
		return LimitWait{}, nil
	}
	w := LimitWait{Key: row.FullKey}
	var rows []backend.RunRow
	err := e.backend(ctx, "Holders", func(ctx context.Context) (err error) {
		if _, w.Max, err = lim.Holding(ctx, w.Key); err != nil {
			return err
		}
		rows, w.Held, err = lim.Holders(ctx, w.Key, limitHolders)
		return err
	})
	if err != nil {
		return LimitWait{}, err
	}
	above, err := e.waitingAbove(ctx, row, rows)
	if err != nil {
		return LimitWait{}, err
	}
	for _, r := range rows {
		w.Holders = append(w.Holders, LimitHolder{Ref: workflow.RunRef{Flow: r.Flow, ID: r.ID}, Status: r.Status, Child: childOf(r), Ancestor: above[r.ID]})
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
func (e *Engine) waitingAbove(ctx context.Context, row backend.RunRow, holders []backend.RunRow) (map[workflow.RunID]bool, error) {
	above := map[workflow.RunID]bool{}
	waits := false
	for _, h := range holders {
		waits = waits || childOf(h) != ""
	}
	for waits && row.Parent != nil && !row.Parent.Detached {
		var up backend.RunRow
		err := e.backend(ctx, "Get", func(ctx context.Context) (err error) {
			up, err = e.be.Get(ctx, workflow.RunRef{ID: row.Parent.Run})
			return err
		})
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

// fullKeysARound is how many full keys one round looks at.
const fullKeysARound = 100

// reportLimitWaits warns of runs that wait for a limit whose holder waits for a
// child (design 6.8): the child, or a run beside it, may need a slot the waiting
// run holds, and then all of them wait for ever. A holder is told once a key,
// until it is seen no more. seen is what the last round told, updated in place.
func (w *Worker) reportLimitWaits(ctx context.Context, seen map[string]bool) {
	lim, ok := w.e.be.(backend.Limiter)
	if !ok || !w.e.Has(backend.CapLimits) {
		return
	}
	now := map[string]bool{}
	var rows []backend.RunRow
	err := w.e.backend(ctx, "Waiters", func(ctx context.Context) (err error) { rows, err = lim.Waiters(ctx, "", fullKeysARound); return err })
	for _, row := range rows {
		if err != nil {
			break
		}
		var lw LimitWait
		if lw, err = w.e.limitWait(ctx, row); err != nil {
			break
		}
		for _, h := range lw.Holders {
			if h.Child == "" {
				continue
			}
			id := lw.Key + "\x00" + string(h.Ref.ID)
			if now[id] = true; seen[id] {
				continue
			}
			level, msg := slog.LevelWarn, "a run waits for a limit whose holder waits for a child: if that child needs what the run holds, they wait for ever"
			if lw.Forever() {
				level, msg = slog.LevelError, "a run waits for ever: its own parent holds the limit it needs and waits for it; give that limit ReleaseWhileWaiting"
			}
			w.e.logf(level, msg, "limit", lw.Key, "run", row.ID, "flow", row.Flow, "holder", h.Ref.ID, "holder_flow", h.Ref.Flow, "child", h.Child)
		}
	}
	if err != nil {
		if ctx.Err() == nil {
			w.e.logf(slog.LevelWarn, "the check of full limits failed", "err", err)
		}
		return
	}
	clear(seen)
	for id := range now {
		seen[id] = true
	}
}
