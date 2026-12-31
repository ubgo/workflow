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

// CheckSends asks at the start of a program whether the running workers accept
// the signals it sends. It is for a program that knows a flow only by a Ref,
// such as a web server: a signal that no version accepts would be kept with the
// run and never be read. Give it the Refs, each with the signals it sends in
// Accepts.
//
// It returns ErrUnknownSignal, once for each signal that no version accepts. One
// version that accepts it is enough; the others are named in the log, since
// their runs would lose the signal. A flow that no worker serves right now
// cannot be checked, nor a worker of an older release that does not say what it
// accepts: both are logged and are no error. So deploy the workers first. It
// compares names and not payload types. It returns ErrUnsupported when the
// backend keeps no versions (backend.CapFlowVersions).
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
