package recorder

import (
	"context"
	"fmt"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// Source is what the Reconciler reads: the runs a page at a time, and a whole
// run with its history. FromEngine makes one of an engine.
type Source interface {
	// Query reads one page of runs, without their calls.
	Query(ctx context.Context, q backend.RunQuery) (backend.RunPage, error)

	// View reads one run with every record that is kept of it.
	View(ctx context.Context, id workflow.RunID) (journal.View, error)
}

// FromEngine is an engine as a Source. Its backend must have the query and
// view abilities (backend.CapQuery, backend.CapView); one without is refused
// with workflow.ErrUnsupported.
func FromEngine(e *engine.Engine) (Source, error) {
	if e == nil {
		return nil, fmt.Errorf("%w: recorder: no engine", workflow.ErrMisuse)
	}
	for _, c := range []backend.Capability{backend.CapQuery, backend.CapView} {
		if !e.Has(c) {
			return nil, fmt.Errorf("%w: recorder: the reconciler needs the backend ability %q", workflow.ErrUnsupported, c)
		}
	}
	v, _ := e.Backend().(backend.Viewer) // CapView: a backend that has it implements Viewer, or answers for one it wraps
	if v == nil {
		return nil, fmt.Errorf("%w: recorder: the backend declares %q but has no View", workflow.ErrUnsupported, backend.CapView)
	}
	return engineSource{e: e, v: v}, nil
}

type engineSource struct {
	e *engine.Engine
	v backend.Viewer
}

func (s engineSource) Query(ctx context.Context, q backend.RunQuery) (backend.RunPage, error) {
	return s.e.Query(ctx, q)
}

func (s engineSource) View(ctx context.Context, id workflow.RunID) (journal.View, error) {
	return s.v.View(ctx, id)
}
