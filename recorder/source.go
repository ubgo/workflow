package recorder

import (
	"context"
	"fmt"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

// Source is what the Reconciler reads: the engine's operator surface (design
// 6.10), the runs a page at a time and a whole run with its history.
type Source interface {
	Query(ctx context.Context, q engine.RunQuery) (engine.RunPage, error)
	View(ctx context.Context, id workflow.RunID) (journal.View, error)
}

// FromEngine is an engine as a Source. Its backend must have the query and
// view abilities (engine.CapQuery, engine.CapView); one without is refused
// with workflow.ErrUnsupported.
func FromEngine(e *engine.Engine) (Source, error) {
	if e == nil {
		return nil, fmt.Errorf("%w: recorder: no engine", workflow.ErrMisuse)
	}
	for _, c := range []engine.Capability{engine.CapQuery, engine.CapView} {
		if !e.Has(c) {
			return nil, fmt.Errorf("%w: recorder: the reconciler needs the backend ability %q", workflow.ErrUnsupported, c)
		}
	}
	v, _ := e.Backend().(engine.Viewer) // CapView: a backend that has it implements Viewer, or answers for one it wraps
	if v == nil {
		return nil, fmt.Errorf("%w: recorder: the backend declares %q but has no View", workflow.ErrUnsupported, engine.CapView)
	}
	return engineSource{e: e, v: v}, nil
}

type engineSource struct {
	e *engine.Engine
	v engine.Viewer
}

func (s engineSource) Query(ctx context.Context, q engine.RunQuery) (engine.RunPage, error) {
	return s.e.Query(ctx, q)
}

func (s engineSource) View(ctx context.Context, id workflow.RunID) (journal.View, error) {
	return s.v.View(ctx, id)
}
