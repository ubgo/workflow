package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/limits"
	"github.com/ubgo/workflow/journal"
)

// Warnings that need reads of their own. They only explain: nothing here
// changes a run or decides anything.

// tooManyLeft says why a run may not end: its end, or its next generation, also
// stops the children still at work, in the same write, and the settle ran into the
// lease. The next pass tries the same again, so the line has what a person can do.
// With fewer than startChunk such children it says nothing: they do not take a
// lease. Nor for a run that was asked to cancel: the claims end that one part by
// part. The look at the children has a tenth of a lease.
func (e *Engine) tooManyLeft(ctx context.Context, run workflow.RunID, set journal.Settlement, err error) {
	if !errors.Is(err, context.DeadlineExceeded) || !set.Status.Ended() && set.Continue == nil {
		return
	}
	vw, err := backend.As[backend.Viewer](e.be, backend.CapView)
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, e.opt.lease/10)
	defer cancel()
	v, err := call(ctx, e, "View", func(ctx context.Context) (journal.View, error) { return vw.View(ctx, run) })
	if err != nil || v.CancelAsked {
		return // the settle's own error is logged already
	}
	n := e.childrenAtWork(ctx, v.Children)
	if n.live < startChunk && (!n.cutShort || n.started < startChunk) {
		return
	}
	atWork := fmt.Sprintf("%d or more", n.live)
	if n.cutShort {
		atWork = "not counted in time"
	}
	e.logf(slog.LevelWarn, "the run may not be able to end: its end also stops its children that are still at work, and that may take longer than the lease. Use a longer Lease, or cancel those children first: Engine.CancelMatching does it by flow, and takes the runs of that flow that other parents started too",
		"run", run, "flow", v.Flow, "children_started", n.started, "at_work", atWork, "child_flows", n.flows)
}

// childCount is what childrenAtWork found.
type childCount struct {
	started  int      // the children the run started, but for detached ones
	live     int      // of them, those still at work; it stops at startChunk
	flows    []string // the flows of the live ones, sorted
	cutShort bool     // a read failed, so live is not all of them
}

// childrenAtWork counts the children of a run that have not ended. It reads the
// youngest first, since they are the likeliest to be at work.
func (e *Engine) childrenAtWork(ctx context.Context, children []journal.ChildLink) (n childCount) {
	flows := map[string]bool{}
	for _, l := range slices.Backward(children) {
		if l.Detached {
			continue
		}
		n.started++
		if n.live == startChunk || n.cutShort { // enough to know, or no time to
			continue
		}
		row, err := call(ctx, e, "Get", func(ctx context.Context) (backend.RunRow, error) {
			return e.be.Get(ctx, workflow.RunRef{ID: l.Run}) // the link stays when the child has ended
		})
		switch {
		case errors.Is(err, workflow.ErrNotFound):
		case err != nil:
			n.cutShort = true
		case !row.Status.Ended():
			n.live++
			flows[row.Flow] = true
		}
	}
	n.flows = slices.Sorted(maps.Keys(flows))
	return n
}

// fullKeysARound is how many full keys one round looks at.
const fullKeysARound = 100

// reportLimitWaits warns of runs that wait for a limit whose holder waits for a
// child: the child, or a run beside it, may need a slot the waiting run holds, and
// then all of them wait for ever. Each holder of a key is reported once, until a
// round does not find it any more. seen has what the last round found, and is
// updated in place; a round that failed leaves it as it was.
func (w *Worker) reportLimitWaits(ctx context.Context, seen map[string]bool) {
	lim, err := backend.As[backend.Limiter](w.e.be, backend.CapLimits)
	if err != nil {
		return
	}
	found, err := w.warnLimitWaits(ctx, lim, seen)
	if err != nil {
		if ctx.Err() == nil {
			w.e.logf(slog.LevelWarn, "the check of full limits failed", "err", err)
		}
		return
	}
	clear(seen)
	maps.Copy(seen, found)
}

// warnLimitWaits is one round of reportLimitWaits: it logs each such holder that
// is not in seen, and returns all of them.
func (w *Worker) warnLimitWaits(ctx context.Context, lim backend.Limiter, seen map[string]bool) (map[string]bool, error) {
	rows, err := call(ctx, w.e, "Waiters", func(ctx context.Context) ([]backend.RunRow, error) { return lim.Waiters(ctx, "", fullKeysARound) })
	if err != nil {
		return nil, err
	}
	found := map[string]bool{}
	for _, row := range rows {
		lw, err := call(ctx, w.e, "LimitWait", func(ctx context.Context) (limits.Wait, error) {
			return limits.WaitOf(ctx, w.e.be, workflow.RunRef{ID: row.ID})
		})
		if errors.Is(err, workflow.ErrNotFound) { // ended and pruned since it was listed
			continue
		}
		if err != nil {
			return nil, err
		}
		for _, h := range lw.Holders {
			if h.Child == "" {
				continue
			}
			id := lw.Key + "\x00" + string(h.Ref.ID)
			found[id] = true
			if seen[id] {
				continue
			}
			level, msg := waitWarning(lw)
			w.e.logf(level, msg, "limit", lw.Key, "run", row.ID, "flow", row.Flow, "holder", h.Ref.ID, "holder_flow", h.Ref.Flow, "child", h.Child)
		}
	}
	return found, nil
}

// waitWarning is how the log speaks of a wait whose holder waits for a child.
func waitWarning(lw limits.Wait) (slog.Level, string) {
	if lw.Forever() {
		return slog.LevelError, "a run waits for ever: its own parent holds the limit it needs and waits for it; give that limit ReleaseWhileWaiting"
	}
	return slog.LevelWarn, "a run waits for a limit whose holder waits for a child: if that child needs what the run holds, they wait for ever"
}
