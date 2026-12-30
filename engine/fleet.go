package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/versions"
)

// ErrWouldStrand refuses a worker under StrictStrand while live runs of one
// of its flows are pinned to an older version it has no body for.
var ErrWouldStrand = errors.New("engine: live runs are pinned to a version no body here serves")

// The engine is the program whose bodies count when a version is set.
var _ versions.Program = (*Engine)(nil)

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
// VersionCount.ForWorkers is how many of its runs a worker has to go on with.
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

// CheckSends is for the start of a program that has only a Ref of a flow, such
// as a web server: it asks whether the live workers take the signals the Ref
// lists in Accepts. ErrUnknownSignal names each signal that no version they
// serve accepts: sent now, it would be kept with the run and never taken. One
// version that accepts it is enough, and so is a body registered with this
// engine; the versions beside it that do not are a line in the log, since their
// runs lose the signal. It compares names, not payload types.
//
// What it cannot know it does not refuse, and logs: a flow no live worker
// serves, and a worker of an older release, which does not say what it accepts.
// So deploy the workers first, or take the error as a warning. It needs
// backend.CapFlowVersions, and no worker.
func (e *Engine) CheckSends(ctx context.Context, refs ...workflow.Definition) error {
	if err := e.need(backend.CapFlowVersions); err != nil {
		return err
	}
	var refused []error
	for _, d := range refs {
		if err := d.Err(); err != nil {
			return err
		}
		sends := accepted(d)
		if len(sends) == 0 {
			continue
		}
		bodies, err := e.bodiesOf(ctx, d.Name())
		if err != nil {
			return err
		}
		if len(bodies) == 0 {
			e.logf(slog.LevelWarn, "signals not checked: no live worker serves the flow", "flow", d.Name(), "signals", sends)
			continue
		}
		served := versionsWhere(bodies, func(backend.ServedVersion) bool { return true })
		silent := versionsWhere(bodies, func(b backend.ServedVersion) bool { return b.Accepts == nil })
		for _, s := range sends {
			taken := slices.ContainsFunc(bodies, func(b backend.ServedVersion) bool { return slices.Contains(b.Accepts, s) })
			without := versionsWhere(bodies, func(b backend.ServedVersion) bool { return b.Accepts != nil && !slices.Contains(b.Accepts, s) })
			switch {
			case taken && without != nil:
				e.logf(slog.LevelWarn, "signal not accepted by every live version: a run of these keeps it and never takes it", "flow", d.Name(), "signal", s, "versions", without)
			case taken:
			case silent != nil:
				e.logf(slog.LevelWarn, "signal not checked: a live worker does not say what it accepts", "flow", d.Name(), "signal", s, "versions", silent)
			default:
				refused = append(refused, fmt.Errorf("%w: flow %s, signal %s: the versions live workers serve are %v", workflow.ErrUnknownSignal, d.Name(), s, served))
			}
		}
	}
	return errors.Join(refused...)
}

// versionsWhere are the versions of the bodies that match, sorted, each once.
func versionsWhere(bodies []backend.ServedVersion, match func(backend.ServedVersion) bool) (vs []int) {
	for _, b := range bodies {
		if match(b) {
			vs = append(vs, b.Version)
		}
	}
	slices.Sort(vs)
	return slices.Compact(vs)
}

// bodiesOf are the bodies of a flow that the live workers serve, and those
// registered here.
func (e *Engine) bodiesOf(ctx context.Context, flow string) ([]backend.ServedVersion, error) {
	var fv backend.FlowVersions
	err := e.backend(ctx, "FlowVersion", func(ctx context.Context) (err error) { fv, err = versions.Read(ctx, e.be, flow); return err })
	if err != nil {
		return nil, err
	}
	var out []backend.ServedVersion
	for _, n := range fv.Nodes {
		out = append(out, n.Bodies[flow]...)
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	for v, d := range e.defs[flow] {
		out = append(out, backend.ServedVersion{Version: v, Accepts: accepted(d)})
	}
	return out, nil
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
		w.logUnserved(v)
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

// beat tells a backend that lists nodes (CapNodes) that this worker lives and
// what it serves, after a claim of the loop and at most once per quarter of
// LiveWithin. A failure is logged and tried again when the next is due: it
// never stops a worker, and is no failed step (Idle).
func (w *Worker) beat(ctx context.Context) {
	nk, ok := w.e.be.(backend.NodeKeeper)
	if !ok || !w.e.Has(backend.CapNodes) {
		return
	}
	within := w.opt.liveWithin
	if within <= 0 {
		within = time.Minute
	}
	now := w.e.opt.clock.Now()
	if !w.beaten.IsZero() && now.Sub(w.beaten) < within/4 {
		return
	}
	w.beaten = now
	n := backend.NodeInfo{Node: w.node, Flows: map[string][]int{}, Bodies: map[string][]backend.ServedVersion{}}
	for name, f := range w.served() {
		n.Bodies[name] = f.Versions
		for _, v := range f.Versions {
			n.Flows[name] = append(n.Flows[name], v.Version)
		}
	}
	err := w.e.backend(ctx, "Heartbeat", func(ctx context.Context) error { return nk.Heartbeat(ctx, n) })
	if err != nil && ctx.Err() == nil {
		w.e.logf(slog.LevelWarn, "heartbeat failed", "node", w.node, "err", err)
	}
}

// leaveWithin bounds how long a clean stop waits for a backend that is down.
const leaveWithin = 5 * time.Second

// leave takes a worker that stopped cleanly, its passes ended, off the
// backend's list, so it holds no flow's version back (design 4.9 point 7). When
// that fails its time leaves the window by itself.
func (w *Worker) leave(ctx context.Context) {
	nk, ok := w.e.be.(backend.NodeKeeper)
	if !ok || !w.e.Has(backend.CapNodes) {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), leaveWithin)
	defer cancel()
	err := w.e.backend(ctx, "Leave", func(ctx context.Context) error { return nk.Leave(ctx, w.node) })
	if err != nil {
		w.e.logf(slog.LevelWarn, "a stopped worker stays listed until its last sign of life is old", "node", w.node, "err", err)
	}
}
