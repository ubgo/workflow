package engine

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/internal/seal"
)

// errSignalTx refuses a start with a signal in the app's transaction.
var errSignalTx = fmt.Errorf("%w: a start with a signal cannot be written in the app's transaction; start it with Start", workflow.ErrMisuse)

// StartTx starts a run inside the app's own transaction (backend.CapTx): the
// run is built as Start builds it, passes the same start interceptors, and is
// written with the backend's StartTx, so it exists only if tx commits. A
// start that carries a signal is refused (ErrMisuse): its delivery to a run
// the key already names would be written outside tx. This engine's workers
// are woken at once; call Wake after the commit to have the run picked up
// before the next poll.
func (e *Engine) StartTx(ctx context.Context, tx *sql.Tx, req workflow.StartRequest) (workflow.RunRef, error) {
	ref := workflow.RunRef{Flow: req.Flow}
	txb, ok := e.be.(backend.TxBackend)
	if !ok || !e.Has(backend.CapTx) {
		return ref, backend.Unsupported(backend.CapTx)
	}
	if tx == nil {
		return ref, fmt.Errorf("%w: StartTx needs the app's transaction", workflow.ErrMisuse)
	}
	if req.Signal != nil {
		return ref, errSignalTx
	}
	return e.intercepted(ctx, req, originOf(ctx, req), func(ctx context.Context, req workflow.StartRequest, origin seal.Origin) (workflow.RunRef, error) {
		if req.Signal != nil { // an interceptor may have added one
			return ref, errSignalTx
		}
		get := func(ctx context.Context, ref workflow.RunRef) (backend.RunRow, error) { return txb.GetTx(ctx, tx, ref) }
		return e.startWith(ctx, req, origin, get, func(ctx context.Context, nr backend.NewRun) ([]backend.Created, error) {
			return txb.StartTx(ctx, tx, nr)
		})
	})
}

// Tx is this engine as a workflow.Host whose starts are written in the app's
// transaction tx (StartTx), so a typed start works as usual:
// fl.Start(ctx, eng.Tx(tx), in). Every other method is the engine's own and
// works outside tx. A start on it fails with ErrUnsupported when the backend
// has no backend.CapTx.
func (e *Engine) Tx(tx *sql.Tx) workflow.Host { return txHost{Engine: e, tx: tx} }

// txHost is an Engine whose Start is StartTx.
type txHost struct {
	*Engine
	tx *sql.Tx
}

func (h txHost) Start(ctx context.Context, req workflow.StartRequest) (workflow.RunRef, error) {
	return h.Engine.StartTx(ctx, h.tx, req)
}
