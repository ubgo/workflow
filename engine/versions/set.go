package versions

import (
	"context"
	"errors"
	"fmt"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// Option is an option of SetCurrent, Ramp and FollowFleet.
type Option interface{ versionOpt(*change) }

type changeFunc func(*change)

func (f changeFunc) versionOpt(c *change) { f(c) }

type change struct {
	reason   string
	force    bool
	expect   int64
	expected bool
}

// Reason is kept in the version log beside who made the change.
func Reason(s string) Option { return changeFunc(func(c *change) { c.reason = s }) }

// Expect makes the change only while the flow's setting is still at the
// revision the caller read (backend.FlowVersions.Rev), else journal.ErrLeaseLost: two
// operators never overwrite each other unseen.
func Expect(rev int64) Option {
	return changeFunc(func(c *change) { c.expect, c.expected = rev, true })
}

// Force allows a version no live worker serves: starts pinned to it wait for
// a worker that does.
func Force() Option { return changeFunc(func(c *change) { c.force = true }) }

// SetCurrent makes v the version Ref starts and ticks are pinned to, in
// manual mode, with no ramp. by names who changed it, for the log. A version
// no live worker serves is refused (ErrMisuse) unless Force.
func SetCurrent(ctx context.Context, p Program, flow string, v int, by string, opts ...Option) error {
	return set(ctx, p, flow, asked(v), opts, func(backend.FlowVersions) backend.FlowVersionOp {
		return backend.FlowVersionOp{Mode: backend.ModeSet, Current: v, By: by}
	})
}

// Ramp sends pct percent of new Ref starts and ticks to version v, the rest
// to the current version; 0 ends the ramp. A version no live worker serves is
// refused (ErrMisuse) unless Force.
func Ramp(ctx context.Context, p Program, flow string, v, pct int, by string, opts ...Option) error {
	if pct < 0 || pct > 100 {
		return fmt.Errorf("%w: a ramp share is 0 to 100, not %d", workflow.ErrMisuse, pct)
	}
	served := asked(v)
	if pct == 0 { // ending a ramp sends nothing to v
		served = 0
	}
	return set(ctx, p, flow, served, opts, func(cur backend.FlowVersions) backend.FlowVersionOp {
		return backend.FlowVersionOp{Mode: backend.ModeSet, Current: cur.Current, Ramp: v, RampPct: pct, By: by}
	})
}

// FollowFleet makes the current version follow the newest version every
// live node serves (fleet mode).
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
		if err := runnable(ctx, p, cur, flow, served); err != nil {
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
