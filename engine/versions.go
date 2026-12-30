package engine

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/versions"
)

// The engine is the program whose bodies count when a version is set.
var _ versions.Host = (*Engine)(nil)

// Versions counts the live runs per flow and pinned version: Served is true
// when a body registered with this engine runs that pin, or a node live within
// the backend's window serves it. A version with 0 runs is not listed: its
// body can be deleted.
func (e *Engine) Versions(ctx context.Context) ([]backend.VersionCount, error) {
	vs, err := e.be.Versions(ctx)
	if err != nil {
		return nil, err
	}
	for i := range vs {
		vs[i].Served = vs[i].Served || e.Serves(vs[i].Flow, vs[i].Pin)
	}
	return vs, nil
}

// Stranded are the live runs of a flow this engine has bodies for, pinned to
// an older version than its newest body here, that no body here and no live
// node serves: a body was deleted too early. Each flow is judged on its own.
func (e *Engine) Stranded(ctx context.Context) ([]backend.VersionCount, error) {
	vs, err := e.Versions(ctx)
	if err != nil {
		return nil, err
	}
	var out []backend.VersionCount
	for _, v := range vs {
		newest := e.newest(v.Flow)
		if newest > 0 && v.Pin < newest && v.Runs > 0 && !v.Served {
			out = append(out, v)
		}
	}
	return out, nil
}

// Unserved are the version counts whose oldest due run has waited longer
// than after with no body here and no live node serving it: page someone.
func (e *Engine) Unserved(ctx context.Context, after time.Duration) ([]backend.VersionCount, error) {
	vs, err := e.Versions(ctx)
	if err != nil {
		return nil, err
	}
	now, err := e.now(ctx)
	if err != nil {
		return nil, err
	}
	var out []backend.VersionCount
	for _, v := range vs {
		if !v.Served && !v.OldestDue.IsZero() && now.Sub(v.OldestDue) >= after {
			out = append(out, v)
		}
	}
	return out, nil
}

// versionKey names one pinned version of one flow.
type versionKey struct {
	flow string
	pin  int
}

// reportUnserved logs the unserved versions (design 4.9 point 5) on a round
// of the loop: once when a version crosses UnservedAfter, once when it clears.
// seen holds what the last round reported and is updated in place.
func (w *Worker) reportUnserved(ctx context.Context, seen map[versionKey]bool) {
	var un []backend.VersionCount
	err := w.e.backend(ctx, "Versions", func(ctx context.Context) (err error) { un, err = w.e.Unserved(ctx, w.opt.unserved); return err })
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
			w.e.logf(slog.LevelError, "unserved runs: due and no live worker serves their version", "flow", v.Flow, "pin", v.Pin,
				"runs", v.Runs, "oldest_due", v.OldestDue, "metric", "workflow.runs.unserved")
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

// newest is the highest version registered here for a flow; 0: none.
func (e *Engine) newest(flow string) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	n := 0
	for v := range e.defs[flow] {
		n = max(n, v)
	}
	return n
}

// strandCheck warns about stranded runs of the worker's flows and, under
// StrictStrand, refuses to start (ErrWouldStrand). Unserved due runs are
// logged too.
func (w *Worker) strandCheck(ctx context.Context) error {
	st, err := w.e.Stranded(ctx)
	if err != nil {
		return err
	}
	mine := w.served()
	var bad []backend.VersionCount
	for _, v := range st {
		if _, ok := mine[v.Flow]; ok {
			bad = append(bad, v)
		}
	}
	for _, v := range bad {
		w.e.logf(slog.LevelWarn, "stranded runs: no body serves their version", "flow", v.Flow, "pin", v.Pin, "runs", v.Runs,
			"metric", "workflow.runs.stranded")
	}
	if len(bad) > 0 && w.opt.strict {
		return fmt.Errorf("%w: flow %s has %d live runs pinned to version %d and no body for it", ErrWouldStrand, bad[0].Flow, bad[0].Runs, bad[0].Pin)
	}
	un, err := w.e.Unserved(ctx, w.opt.unserved)
	if err != nil {
		return err
	}
	for _, v := range un {
		w.e.logf(slog.LevelError, "unserved runs: due and no live worker serves their version", "flow", v.Flow, "pin", v.Pin,
			"runs", v.Runs, "oldest_due", v.OldestDue)
	}
	return nil
}

// startStrands refuses a typed start of a version no body here serves, older
// than the flow's newest body here: a lagging web tier would make stranded
// runs. An engine with no body of the flow judges nothing.
func (e *Engine) startStrands(flow string, version int) error {
	newest := e.newest(flow)
	if version <= 0 || newest == 0 || version >= newest {
		return nil
	}
	if e.Serves(flow, version) {
		return nil
	}
	return fmt.Errorf("%w: flow %s version %d: no body here serves it and version %d is newer", ErrWouldStrand, flow, version, newest)
}

// Move pins a run that has not ended to another version: that version's
// body runs its next pass. It refuses a version no body of this engine, and
// no node live within the last minute, serves (ErrMisuse).
func (e *Engine) Move(ctx context.Context, ref workflow.RunRef, version int) error {
	mv, ok := e.be.(backend.Mover)
	if !ok || !e.Has(backend.CapMove) {
		return backend.Unsupported(backend.CapMove)
	}
	row, err := e.target(ctx, ref, "move")
	if err != nil {
		return err
	}
	if err := e.servedSomewhere(ctx, row.Flow, version); err != nil {
		return err
	}
	if err := mv.Move(ctx, row.ID, version); err != nil {
		return err
	}
	e.wake.Notify()
	return nil
}

// MoveMatching moves up to n runs of a flow pinned to one version, as Move
// does each.
func (e *Engine) MoveMatching(ctx context.Context, f backend.MoveFilter, version, n int) (int, error) {
	mv, ok := e.be.(backend.BulkMover)
	if !ok || !e.Has(backend.CapMoveMatching) {
		return 0, backend.Unsupported(backend.CapMoveMatching)
	}
	if err := e.servedSomewhere(ctx, f.Flow, version); err != nil {
		return 0, err
	}
	moved, err := mv.MoveMatching(ctx, f, version, n)
	if moved > 0 {
		e.wake.Notify()
	}
	return moved, err
}

// servedSomewhere refuses a version that neither a body here nor a live node
// serves exactly, so a typo never strands a run.
func (e *Engine) servedSomewhere(ctx context.Context, flow string, version int) error {
	e.mu.Lock()
	_, here := e.defs[flow][version]
	e.mu.Unlock()
	if here {
		return nil
	}
	return e.backend(ctx, "Nodes", func(ctx context.Context) error { return versions.OnLiveNode(ctx, e.be, flow, version) })
}
