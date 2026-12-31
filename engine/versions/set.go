package versions

import (
	"context"
	"errors"
	"fmt"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/journal"
)

// Option changes one setting of SetCurrent, Ramp and FollowFleet.
type Option interface{ versionOpt(*change) }

type changeFunc func(*change)

func (f changeFunc) versionOpt(c *change) { f(c) }

type change struct {
	reason   string
	force    bool
	expect   int64
	expected bool
}

// Reason is a text saved with the change in the log of the flow's versions, such
// as a ticket.
func Reason(s string) Option { return changeFunc(func(c *change) { c.reason = s }) }

// Expect makes the change only when the flow's setting is still the one the
// caller read: rev is its FlowVersions.Rev. Else the change returns
// journal.ErrLeaseLost and nothing happens. Use it when a person decides on a
// page, so that two people do not overwrite each other.
func Expect(rev int64) Option {
	return changeFunc(func(c *change) { c.expect, c.expected = rev, true })
}

// Force allows a version that no running worker serves. Runs started on it wait
// until a worker does.
func Force() Option { return changeFunc(func(c *change) { c.force = true }) }

// SetCurrent makes v the version of new runs that name none: starts through a
// Ref without a Version, and ticks of schedules. From then on the workers no
// longer move it by themselves (FollowFleet gives that back), and a ramp ends.
// Runs that exist keep their version. by is who did it, for the log.
//
// It returns ErrMisuse for a version below 1, and for one that neither this
// program nor a running worker serves, unless Force; journal.ErrLeaseLost when
// somebody else changed the setting meanwhile; and ErrUnsupported when the
// backend keeps no versions (backend.CapFlowVersions).
func SetCurrent(ctx context.Context, p Program, flow string, v int, by string, opts ...Option) error {
	return set(ctx, p, flow, asked(v), opts, func(backend.FlowVersions) backend.FlowVersionOp {
		return backend.FlowVersionOp{Mode: backend.ModeSet, Current: v, By: by}
	})
}

// Ramp gives pct percent of the new runs that name no version to version v, and
// the rest to the current version. Use it to try new code on a few runs first:
// raise pct step by step, then call SetCurrent. A pct of 0 ends the ramp, whatever
// v is, and the setting then names no version for a ramp.
//
// Call SetCurrent for the old version before you deploy v. Otherwise the workers
// make v the current version by themselves once all of them serve it, and every
// new run gets it. Ramp sets the versions by hand, as SetCurrent does, and has the
// same errors, and ErrMisuse for a pct that is not 0 to 100. A version below 0 is
// refused with a pct of 0 too.
func Ramp(ctx context.Context, p Program, flow string, v, pct int, by string, opts ...Option) error {
	if pct < 0 || pct > 100 {
		return fmt.Errorf("%w: a ramp share is 0 to 100, not %d", workflow.ErrMisuse, pct)
	}
	served := asked(v)
	if pct == 0 && v >= 0 { // ending a ramp sends nothing to v, and leaves no version of one
		served, v = 0, 0
	}
	return set(ctx, p, flow, served, opts, func(cur backend.FlowVersions) backend.FlowVersionOp {
		return backend.FlowVersionOp{Mode: backend.ModeSet, Current: cur.Current, Ramp: v, RampPct: pct, By: by}
	})
}

// FollowFleet lets the workers decide again, which is the default: the current
// version is the highest one that every running worker serves, so it moves by
// itself when a deploy is complete, and back after a rollback. It ends a ramp.
// Its errors are those of SetCurrent, but for the check of a version.
func FollowFleet(ctx context.Context, p Program, flow, by string, opts ...Option) error {
	return set(ctx, p, flow, 0, opts, func(backend.FlowVersions) backend.FlowVersionOp {
		return backend.FlowVersionOp{Mode: backend.ModeFleet, By: by}
	})
}

// asked is v as a version to check: one below 1 is no version, and -1 says so.
func asked(v int) int {
	if v < 1 {
		return -1
	}
	return v
}

// set makes one change of a flow's version setting under the revision it
// read, or the one the caller expects. served is the version new runs would be
// pinned to; 0: none to check. next is the setting that follows the one read.
func set(ctx context.Context, p Program, flow string, served int, opts []Option, next func(backend.FlowVersions) backend.FlowVersionOp) error {
	if err := hostkit.HostCall(ctx, "a change of a flow's versions"); err != nil {
		return err
	}
	if err := hostkit.CheckFlowName(flow); err != nil { // the change makes the row of a flow that has none
		return err
	}
	var c change
	for _, o := range opts {
		if o != nil {
			o.versionOpt(&c)
		}
	}
	if served < 0 {
		return fmt.Errorf("%w: versions of flow %s count from 1", workflow.ErrMisuse, flow)
	}
	cur, err := Read(ctx, p.Backend(), flow)
	if err != nil {
		return err
	}
	if served != 0 && !c.force {
		if err := runnable(p, cur, flow, served); err != nil {
			return err
		}
	}
	op := next(cur)
	op.Flow, op.Change, op.Rev, op.Reason = flow, true, cur.Rev, c.reason
	if c.expected {
		op.Rev = c.expect
	}
	_, err = flowVersion(ctx, p.Backend(), op)
	if errors.Is(err, journal.ErrLeaseLost) {
		return &staleError{flow, op.Rev}
	}
	return err
}

// staleError matches journal.ErrLeaseLost, whose own text speaks of a run.
type staleError struct {
	flow string
	rev  int64
}

func (e *staleError) Error() string {
	return fmt.Sprintf("workflow: the version setting of flow %s changed since revision %d: read it again", e.flow, e.rev)
}

func (e *staleError) Unwrap() error { return journal.ErrLeaseLost }
