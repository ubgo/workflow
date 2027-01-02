package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/versions"
)

// ErrWouldStrand is returned by Worker.Start under StrictStrand when runs that
// have not ended need an older version of a flow than the newest body here and no
// program serves it any more, and by a start that asks for such a version. Register
// the old body again, or move the runs (Engine.Move). Runs of a newer version, as
// after a rollback, are no reason for it: see StrictStrand.
var ErrWouldStrand = errors.New("engine: live runs are pinned to a version no body here serves")

// The engine is the program whose bodies count when a version is set.
var _ versions.Program = (*Engine)(nil)

// Versions counts the runs that have not ended by flow and version, and says of
// each version whether something serves it: a body registered with this engine
// or a worker seen lately. A body counts from Register on, also before its worker
// starts and on a StartOnly engine. Use it to see when an old version may be
// deleted from the code: a version with no runs is not in the list.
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

// Stranded lists the versions with runs that have not ended and that nothing
// serves any more, though this engine has a newer body of the flow: their code
// was deleted too early. It looks only at flows that this engine has a body for.
// Put the old body back, or move the runs (Engine.Move). Runs of a newer version than
// the bodies here, as after a rollback, are not in it: Versions and Unserved have them.
func (e *Engine) Stranded(ctx context.Context) ([]backend.VersionCount, error) {
	vs, err := e.Versions(ctx)
	if err != nil {
		return nil, err
	}
	return e.strandedOf(vs), nil
}

// strandedOf are the stranded ones of vs (Stranded).
func (e *Engine) strandedOf(vs []backend.VersionCount) []backend.VersionCount {
	var out []backend.VersionCount
	for _, v := range vs {
		_, newest := e.bodies.newest(v.Flow)
		if newest > 0 && v.Pin < newest && v.Runs > 0 && !v.Served {
			out = append(out, v)
		}
	}
	return out
}

// Unserved lists the versions whose oldest due run has waited longer than after
// with nothing that serves it. Use it for an alert: somebody has to deploy a
// worker with that version. VersionCount.ForWorkers is how many of its runs wait
// for a worker, without those that wait for a person.
//
// As in Versions, a body registered with this engine serves its version, whether
// its worker runs or not. A program that registers flows and runs no worker, such
// as a StartOnly web server that wants its starts checked, therefore hears nothing
// when all workers are down: ask from an engine that has no bodies.
func (e *Engine) Unserved(ctx context.Context, after time.Duration) ([]backend.VersionCount, error) {
	vs, err := e.Versions(ctx)
	if err != nil {
		return nil, err
	}
	now, err := e.now(ctx)
	if err != nil {
		return nil, err
	}
	return unservedOf(vs, now, after), nil
}

// unservedOf are the unserved ones of vs (Unserved).
func unservedOf(vs []backend.VersionCount, now time.Time, after time.Duration) []backend.VersionCount {
	var out []backend.VersionCount
	for _, v := range vs {
		if !v.Served && !v.OldestDue.IsZero() && now.Sub(v.OldestDue) >= after {
			out = append(out, v)
		}
	}
	return out
}

// Lacked lists the runs that nobody opens for want of a key: they are due longer
// than after, and need something this engine's codec does not have. There is one
// entry for each flow and need. Use it for an alert, in a program with the codec
// of the workers: somebody has to give them the key back, or cancel the runs.
//
// When the answer is Partial, a run it does not name may still wait for a key: an
// alert may trust what it found, and must not take an entry that is gone for solved.
//
// A paused run is not in it, nor one that waits for anything but a worker. It
// returns ErrUnsupported on a backend without backend.CapNeeds.
func (e *Engine) Lacked(ctx context.Context, after time.Duration) (backend.LackedPage, error) {
	l, err := backend.As[backend.NeedLister](e.be, backend.CapNeeds)
	if err != nil {
		return backend.LackedPage{}, err
	}
	return e.lacked(ctx, l, after, nil)
}

// lacked is Lacked for some flows; none is all.
func (e *Engine) lacked(ctx context.Context, l backend.NeedLister, after time.Duration, flows []string) (backend.LackedPage, error) {
	now, err := e.now(ctx)
	if err != nil {
		return backend.LackedPage{}, err
	}
	return l.Lacked(ctx, backend.LackedQuery{Holds: e.holds(), Flows: flows, Before: now.Add(-after)})
}

// strandCheck warns about stranded runs of the worker's flows and, under
// StrictStrand, refuses to start (ErrWouldStrand). Unserved due runs are
// logged too. It only warns without StrictStrand, so a backend that gives no answer
// within one lease does not keep that worker from its work.
func (w *Worker) strandCheck(ctx context.Context) error {
	bctx, cancel := w.e.bounded(ctx)
	defer cancel()
	var vs []backend.VersionCount
	err := guard("Versions", func() (err error) { vs, err = w.e.Versions(bctx); return err })
	switch {
	case err != nil && bctx.Err() != nil && ctx.Err() == nil && !w.opt.strict:
		w.e.logf(slog.LevelWarn, "the look for stranded runs had no answer within one lease; the worker starts without it", "err", err)
		return nil
	case err != nil:
		return err
	}
	st := w.e.strandedOf(vs)
	mine := w.served()
	var bad []backend.VersionCount
	for _, v := range st {
		if _, ok := mine[v.Flow]; ok {
			bad = append(bad, v)
		}
	}
	for _, v := range bad {
		w.e.logf(slog.LevelWarn, "stranded runs: no body serves their version", "flow", v.Flow, "pin", v.Pin, "runs", v.Runs)
	}
	if len(bad) > 0 && w.opt.strict {
		return fmt.Errorf("%w: flow %s has %d live runs pinned to version %d and no body for it", ErrWouldStrand, bad[0].Flow, bad[0].Runs, bad[0].Pin)
	}
	for _, v := range unservedOf(vs, w.since, w.opt.unserved) {
		w.logUnserved(v)
	}
	return nil
}

// startStrands refuses a typed start of a version no body here serves, older
// than the flow's newest body here: a lagging web tier would make stranded
// runs. An engine with no body of the flow judges nothing.
func (e *Engine) startStrands(flow string, version int) error {
	_, newest := e.bodies.newest(flow)
	if version <= 0 || newest == 0 || version >= newest {
		return nil
	}
	if e.Serves(flow, version) {
		return nil
	}
	return fmt.Errorf("%w: flow %s version %d: no body here serves it and version %d is newer", ErrWouldStrand, flow, version, newest)
}
