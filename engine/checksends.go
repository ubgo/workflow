package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/versions"
)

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
	fv, err := call(ctx, e, "FlowVersion", func(ctx context.Context) (backend.FlowVersions, error) { return versions.Read(ctx, e.be, flow) })
	if err != nil {
		return nil, err
	}
	var out []backend.ServedVersion
	for _, n := range fv.Nodes {
		out = append(out, n.Bodies[flow]...)
	}
	for v, d := range e.bodies.versions(flow) {
		out = append(out, backend.ServedVersion{Version: v, Accepts: accepted(d)})
	}
	return out, nil
}
