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
		_, newest := e.bodies.newest(v.Flow)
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
	_, newest := e.bodies.newest(flow)
	if version <= 0 || newest == 0 || version >= newest {
		return nil
	}
	if e.Serves(flow, version) {
		return nil
	}
	return fmt.Errorf("%w: flow %s version %d: no body here serves it and version %d is newer", ErrWouldStrand, flow, version, newest)
}
