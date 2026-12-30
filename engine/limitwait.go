package engine

import (
	"context"
	"errors"
	"log/slog"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/limits"
)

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
		var lw limits.Wait
		err = w.e.backend(ctx, "LimitWait", func(ctx context.Context) (err error) {
			lw, err = limits.WaitOf(ctx, w.e.be, workflow.RunRef{ID: row.ID})
			return err
		})
		if errors.Is(err, workflow.ErrNotFound) { // ended and pruned since it was listed
			err = nil
			continue
		}
		if err != nil {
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
