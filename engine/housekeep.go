package engine

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/limits"
)

// housekeepEvery is how often the loop prunes and looks for unserved runs.
const housekeepEvery = 5 * time.Minute

// pruneChunk is how many runs one Prune call deletes; pruneChunks bounds the
// calls of one round, and one lease its time, so neither a backlog nor a slow
// store holds the loop for long: the rest waits for the next round.
const (
	pruneChunk  = 500
	pruneChunks = 20
)

// housekeeping is the loop's periodic work: when it is next due, on the
// engine's clock, and the unserved versions already reported.
type housekeeping struct {
	next     time.Time
	unserved map[versionKey]bool
	blocked  map[string]bool // limit keys and holders already warned of
}

// housekeep prunes and reports unserved runs when a round is due.
func (w *Worker) housekeep(ctx context.Context, hk *housekeeping) {
	now := w.e.opt.clock.Now()
	if now.Before(hk.next) {
		return
	}
	hk.next = now.Add(housekeepEvery)
	defer w.e.recovered("housekeeping", nil) // a panic skips the round: the next comes as usual
	w.prune(ctx)
	w.reportUnserved(ctx, hk.unserved)
	w.reportLimitWaits(ctx, hk.blocked)
}

// prune deletes final runs that ended more than the retention ago, by the
// backend's clock, in chunks; off when no retention is set.
func (w *Worker) prune(ctx context.Context) {
	if w.e.opt.retention <= 0 {
		return
	}
	p, err := backend.As[backend.Pruner](w.e.be, backend.CapPrune)
	if err != nil { // begin refused to start without it
		return
	}
	now, err := w.e.now(ctx)
	if err != nil {
		w.e.logf(slog.LevelWarn, "prune skipped", "err", err)
		return
	}
	before := now.Add(-w.e.opt.retention)
	req := backend.PruneRequest{Before: before, KeysBefore: w.e.keysBefore(now), N: pruneChunk}
	// the round, not each call: a slow store never holds up claims and ticks for
	// long
	ctx, cancel := w.e.bounded(ctx)
	defer cancel()
	for range pruneChunks {
		n, err := call(ctx, w.e, "Prune", func(ctx context.Context) (int, error) { return p.Prune(ctx, req) })
		if err != nil {
			if ctx.Err() == nil {
				w.e.logf(slog.LevelWarn, "prune failed", "err", err)
			}
			return
		}
		if n < pruneChunk {
			return
		}
	}
}

// versionKey names one pinned version of one flow.
type versionKey struct {
	flow string
	pin  int
}

// reportUnserved logs the unserved versions on a round
// of the loop: once when a version crosses UnservedAfter, once when it clears.
// seen holds what the last round reported and is updated in place.
func (w *Worker) reportUnserved(ctx context.Context, seen map[versionKey]bool) {
	un, err := call(ctx, w.e, "Versions", func(ctx context.Context) ([]backend.VersionCount, error) { return w.e.Unserved(ctx, w.opt.unserved) })
	if err != nil {
		if ctx.Err() == nil {
			w.e.logf(slog.LevelWarn, "unserved check failed", "err", err)
		}
		return
	}
	now := map[versionKey]bool{}
	for _, v := range un {
		k := versionKey{v.Flow, v.Pin}
		now[k] = true
		if !seen[k] {
			w.logUnserved(v)
		}
	}
	for k := range seen {
		if !now[k] {
			w.e.logf(slog.LevelInfo, "unserved runs cleared", "flow", k.flow, "pin", k.pin)
			delete(seen, k)
		}
	}
	for k := range now {
		seen[k] = true
	}
}

// logUnserved writes the line of one unserved version, with the runs the metric
// it names counts.
func (w *Worker) logUnserved(v backend.VersionCount) {
	w.e.logf(slog.LevelError, "unserved runs: due and no live worker serves their version", "flow", v.Flow, "pin", v.Pin,
		"runs", v.ForWorkers(), "oldest_due", v.OldestDue, "metric", "workflow.runs.unserved")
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
