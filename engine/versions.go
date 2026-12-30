package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// Versions counts the live runs per flow and pinned version: Served is true when a body registered with this engine runs that
// pin, or a node live within the backend's window serves it. A version with
// 0 runs is not listed: its body can be deleted.
func (e *Engine) Versions(ctx context.Context) ([]backend.VersionCount, error) {
	vs, err := e.be.Versions(ctx)
	if err != nil {
		return nil, err
	}
	for i := range vs {
		if _, ok := e.body(vs[i].Flow, vs[i].Pin); ok {
			vs[i].Served = true
		}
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
	if _, ok := e.body(flow, version); ok {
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

// liveNodeWindow is how recent a node's heartbeat must be for Move to count
// the versions it serves.
const liveNodeWindow = time.Minute

// servedSomewhere refuses a version that neither a body here nor a live
// node's heartbeat serves exactly, so a typo never strands a run.
func (e *Engine) servedSomewhere(ctx context.Context, flow string, version int) error {
	e.mu.Lock()
	_, here := e.defs[flow][version]
	e.mu.Unlock()
	if here {
		return nil
	}
	nodes, err := e.liveNodes(ctx, flow)
	if err != nil {
		return err
	}
	for _, n := range nodes {
		if slices.Contains(n.Flows[flow], version) {
			return nil
		}
	}
	return fmt.Errorf("%w: no body of flow %s version %d is registered here or served by a live node", workflow.ErrMisuse, flow, version)
}

// runnable refuses a version that no body here and no live node can run: a
// body of that version, or one that upgrades from it (4.9 point 7).
func (e *Engine) runnable(ctx context.Context, flow string, version int) error {
	e.mu.Lock()
	for v, d := range e.defs[flow] {
		if journal.Takes(version, v, d.UpgradeFrom()) {
			e.mu.Unlock()
			return nil
		}
	}
	e.mu.Unlock()
	if fv, ok := e.be.(backend.FlowVersioner); ok && e.Has(backend.CapFlowVersions) {
		cur, err := fv.FlowVersion(ctx, backend.FlowVersionOp{Flow: flow})
		if err != nil {
			return err
		}
		for _, n := range cur.Nodes {
			if _, ok := (backend.ServedFlow{Versions: n.Bodies[flow]}).Body(version); ok {
				return nil
			}
		}
	}
	return e.servedSomewhere(ctx, flow, version)
}

// liveNodes are the nodes of a flow seen within liveNodeWindow, from the flow
// row, whose LiveWithin may be shorter, else from the node list.
func (e *Engine) liveNodes(ctx context.Context, flow string) ([]backend.NodeInfo, error) {
	fv, ok := e.be.(backend.FlowVersioner)
	if !ok || !e.Has(backend.CapFlowVersions) {
		if nk, ok := e.be.(backend.NodeKeeper); ok && e.Has(backend.CapNodes) {
			return nk.Nodes(ctx, liveNodeWindow)
		}
		return nil, nil
	}
	v, err := fv.FlowVersion(ctx, backend.FlowVersionOp{Flow: flow})
	if err != nil {
		return nil, err
	}
	now, err := e.now(ctx)
	if err != nil {
		return nil, err
	}
	var out []backend.NodeInfo
	for _, n := range v.Nodes {
		if now.Sub(n.Seen) <= liveNodeWindow {
			out = append(out, n)
		}
	}
	return out, nil
}

// FlowVersions reads a flow's version setting and its log.
func (e *Engine) FlowVersions(ctx context.Context, flow string) (backend.FlowVersions, error) {
	return e.flowVersion(ctx, backend.FlowVersionOp{Flow: flow})
}

// VersionOption is an option of SetCurrentVersion, RampVersion and FollowFleet.
type VersionOption func(*versionChange)

type versionChange struct {
	reason   string
	force    bool
	expect   int64
	expected bool
}

// Reason is kept in the version log beside who made the change.
func Reason(s string) VersionOption { return func(c *versionChange) { c.reason = s } }

// Expect makes the change only while the flow's setting is still at the
// revision the caller read (FlowVersions.Rev), else ErrLeaseLost: two
// operators never overwrite each other unseen.
func Expect(rev int64) VersionOption {
	return func(c *versionChange) { c.expect, c.expected = rev, true }
}

// Force allows a version no live worker serves: starts pinned to it wait for
// a worker that does.
func Force() VersionOption { return func(c *versionChange) { c.force = true } }

// SetCurrentVersion makes v the version Ref starts and ticks are pinned to,
// in manual mode, with no ramp. by names who changed it, for the log. A
// version no live worker serves is refused (ErrMisuse) unless Force.
func (e *Engine) SetCurrentVersion(ctx context.Context, flow string, v int, by string, opts ...VersionOption) error {
	return e.changeVersion(ctx, flow, asked(v), opts, func(backend.FlowVersions) backend.FlowVersionOp {
		return backend.FlowVersionOp{Mode: "set", Current: v, By: by}
	})
}

// RampVersion sends pct percent of new Ref starts and ticks to version v,
// the rest to the current version; 0 ends the ramp. A version no live worker
// serves is refused (ErrMisuse) unless Force.
func (e *Engine) RampVersion(ctx context.Context, flow string, v, pct int, by string, opts ...VersionOption) error {
	if pct < 0 || pct > 100 {
		return fmt.Errorf("%w: a ramp share is 0 to 100, not %d", workflow.ErrMisuse, pct)
	}
	served := asked(v)
	if pct == 0 { // ending a ramp sends nothing to v
		served = 0
	}
	return e.changeVersion(ctx, flow, served, opts, func(cur backend.FlowVersions) backend.FlowVersionOp {
		return backend.FlowVersionOp{Mode: "set", Current: cur.Current, Ramp: v, RampPct: pct, By: by}
	})
}

// FollowFleet makes the current version follow the newest version every
// live node serves (fleet mode).
func (e *Engine) FollowFleet(ctx context.Context, flow, by string, opts ...VersionOption) error {
	return e.changeVersion(ctx, flow, 0, opts, func(backend.FlowVersions) backend.FlowVersionOp { return backend.FlowVersionOp{Mode: "fleet", By: by} })
}

// asked is v as a version to check: one below 1 is no version, and -1 says so.
func asked(v int) int {
	if v < 1 {
		return -1
	}
	return v
}

// changeVersion makes one change of a flow's version setting under the
// revision it read, or the one the caller expects. served is the version new
// runs would be pinned to; 0: none to check.
func (e *Engine) changeVersion(ctx context.Context, flow string, served int, opts []VersionOption, change func(backend.FlowVersions) backend.FlowVersionOp) error {
	var c versionChange
	for _, o := range opts {
		o(&c)
	}
	if served < 0 {
		return fmt.Errorf("%w: versions of flow %s count from 1", workflow.ErrMisuse, flow)
	}
	cur, err := e.FlowVersions(ctx, flow)
	if err != nil {
		return err
	}
	if served != 0 && !c.force {
		if err := e.runnable(ctx, flow, served); err != nil {
			return err
		}
	}
	op := change(cur)
	op.Flow, op.Change, op.Rev, op.Reason = flow, true, cur.Rev, c.reason
	if c.expected {
		op.Rev = c.expect
	}
	_, err = e.flowVersion(ctx, op)
	return err
}

func (e *Engine) flowVersion(ctx context.Context, op backend.FlowVersionOp) (backend.FlowVersions, error) {
	fv, ok := e.be.(backend.FlowVersioner)
	if !ok || !e.Has(backend.CapFlowVersions) {
		return backend.FlowVersions{}, backend.Unsupported(backend.CapFlowVersions)
	}
	return fv.FlowVersion(ctx, op)
}

// Export reads a run's whole history (its current generation), the form
// workflowtest.Replay replays.
func (e *Engine) Export(ctx context.Context, ref workflow.RunRef) (journal.View, error) {
	vw, ok := e.be.(backend.Viewer)
	if !ok || !e.Has(backend.CapView) {
		return journal.View{}, backend.Unsupported(backend.CapView)
	}
	row, err := e.find(ctx, ref)
	if err != nil {
		return journal.View{}, err
	}
	v, err := vw.View(ctx, row.ID)
	v.Tick = row.Tick.UTC() // Info(ctx).Tick must read the same in a replay
	return v, err
}

// ExportOption bounds what ExportLive writes.
type ExportOption interface{ exportOpt(*exportOptions) }

type exportOptions struct{ live, done int }

type exportFunc func(*exportOptions)

func (f exportFunc) exportOpt(o *exportOptions) { f(o) }

// PerVersion is how many live runs of each version ExportLive writes; 20 by
// default.
func PerVersion(n int) ExportOption { return exportFunc(func(o *exportOptions) { o.live = n }) }

// DoneSample is how many done runs of each version ExportLive writes, the last
// ended first; 5 by default.
func DoneSample(n int) ExportOption { return exportFunc(func(o *exportOptions) { o.done = n }) }

// ExportLive writes histories to dir for the replay gate, as JSON files named as
// workflowtest.WriteHistory names them: of every version with a live run and
// every version this engine has a body for, up to PerVersion live runs and
// DoneSample done ones. A live run waits somewhere, so its history does not
// reach a call that was added after that place; a done one reaches every call.
// It returns how many it wrote.
func (e *Engine) ExportLive(ctx context.Context, dir string, opts ...ExportOption) (int, error) {
	o := exportOptions{live: 20, done: 5}
	for _, opt := range opts {
		opt.exportOpt(&o)
	}
	ls, ok := e.be.(backend.Lister)
	if !ok || !e.Has(backend.CapLive) {
		return 0, backend.Unsupported(backend.CapLive)
	}
	vs, err := e.be.Versions(ctx)
	if err != nil {
		return 0, err
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return 0, err
	}
	n := 0
	for _, v := range e.withOwn(vs) {
		live, err := ls.Live(ctx, v.Flow, v.Pin, o.live)
		if err != nil {
			return n, err
		}
		done, err := ls.Done(ctx, v.Flow, v.Pin, o.done)
		if err != nil {
			return n, err
		}
		for _, id := range append(live, done...) {
			if err := e.exportOne(ctx, dir, id); err != nil {
				return n, err
			}
			n++
		}
	}
	return n, nil
}

// withOwn is vs and the versions this engine has a body for that have no live run.
func (e *Engine) withOwn(vs []backend.VersionCount) []backend.VersionCount {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := slices.Clone(vs)
	for flow, bodies := range e.defs {
		for v := range bodies {
			if !slices.ContainsFunc(vs, func(c backend.VersionCount) bool { return c.Flow == flow && c.Pin == v }) {
				out = append(out, backend.VersionCount{Flow: flow, Pin: v})
			}
		}
	}
	return out
}

func (e *Engine) exportOne(ctx context.Context, dir string, id workflow.RunID) error {
	h, err := e.Export(ctx, workflow.RunRef{ID: id})
	if errors.Is(err, workflow.ErrNotFound) { // ended and pruned since the count
		return nil
	}
	if err != nil {
		return err
	}
	h.Past, h.Page = nil, nil // a replay never reads older attempts
	b, err := json.MarshalIndent(h, "", "  ")
	if err != nil {
		return err
	}
	name := fmt.Sprintf("%s.v%d.%s.json", h.Flow, h.Pin, h.Instance) // workflowtest.WriteHistory's name
	return os.WriteFile(filepath.Join(dir, name), append(b, '\n'), 0o644)
}
