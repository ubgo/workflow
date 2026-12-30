package engine

import (
	"context"
	"errors"
	"log/slog"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// tooManyLeft says why a run does not end: its end, or its next generation,
// cancels the children it left in the same write, and that write took longer
// than the lease. The next pass tries the same again, so the line has what a
// person can do about it.
func (e *Engine) tooManyLeft(ctx context.Context, run workflow.RunID, set journal.Settlement, err error) {
	if !errors.Is(err, context.DeadlineExceeded) || !set.Status.Ended() && set.Continue == nil {
		return
	}
	vw, ok := e.be.(backend.Viewer)
	if !ok || !e.Has(backend.CapView) {
		return
	}
	var v journal.View
	if err := e.backend(ctx, "View", func(ctx context.Context) (err error) { v, err = vw.View(ctx, run); return err }); err != nil {
		return // the settle's own error is logged already
	}
	n := 0
	for _, l := range v.Children {
		if !l.Detached {
			n++
		}
	}
	if n > 0 {
		e.logf(slog.LevelWarn, "the run cannot end: it also cancels the children it left, and that takes longer than the lease; cancel them first with Engine.CancelMatching, or use a longer Lease", "run", run, "flow", v.Flow, "children", n)
	}
}
