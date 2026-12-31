package engine

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/internal/seal"
	"github.com/ubgo/workflow/journal"
)

// Start creates a run and returns its ref. Most programs call Start of the flow
// instead, which encodes the input and calls this one.
//
// When the key already names a run, it returns that run's ref with ErrExists,
// after it sent the signal of the request, if there is one, to that run. When
// that run was started with another input it returns ErrKeyConflict. It returns
// ErrSkipped when a limit with SkipWhenFull is full, ErrWouldStrand for a
// version that is older than the bodies here and that none of them serves,
// ErrUnsupported for a queue, priority, label or limit on a backend without it,
// and ErrMisuse for a request that is not complete.
func (e *Engine) Start(ctx context.Context, req workflow.StartRequest) (workflow.RunRef, error) {
	return e.intercepted(ctx, req, originOf(ctx, req), e.start)
}

// start is Start past the interceptors.
func (e *Engine) start(ctx context.Context, req workflow.StartRequest, origin seal.Origin) (workflow.RunRef, error) {
	return e.startWith(ctx, req, origin, e.be.Get, func(ctx context.Context, nr backend.NewRun) ([]backend.Created, error) {
		cs, err := e.be.Create(ctx, nr)
		if err == nil {
			e.noticeCreated([]backend.NewRun{nr}, cs)
		}
		return cs, err
	})
}

// getRun reads a run row.
type getRun = func(ctx context.Context, ref workflow.RunRef) (backend.RunRow, error)

// createRun writes one new run.
type createRun = func(context.Context, backend.NewRun) ([]backend.Created, error)

// startAgain is how often a start with a signal is made again because the run
// that held its key ended before the signal reached it.
const startAgain = 3

// startWith builds the run and writes it with create: the backend's Create,
// or its StartTx in the app's transaction; get is the read that belongs to it,
// Get or GetTx: a start in the app's transaction reads nothing beside it.
// origin is the one taken at entry.
//
// The signal of a start whose key is held goes to that run in a second write.
// When the run ended between the two, it kept nothing of the signal, and the
// start is made again: the key is free now, unless it is kept, which the same
// run holding it again says.
func (e *Engine) startWith(ctx context.Context, req workflow.StartRequest, origin seal.Origin, get getRun, create createRun) (workflow.RunRef, error) {
	var ended workflow.RunID
	for again := 0; ; again++ {
		ref, late, err := e.startOnce(ctx, req, origin, get, create)
		if !late || ref.ID == ended || again == startAgain {
			return ref, err
		}
		ended = ref.ID
	}
}

// startOnce is one round of startWith. late says that the run that held the
// key had ended when the signal came to it, which err says too.
func (e *Engine) startOnce(ctx context.Context, req workflow.StartRequest, origin seal.Origin, get getRun, create createRun) (ref workflow.RunRef, late bool, err error) {
	ref = workflow.RunRef{Flow: req.Flow}
	nr, err := e.newRun(ctx, req, origin, get)
	if err != nil {
		return ref, false, err
	}
	keys, err := e.startKeys(req)
	if err != nil {
		return ref, false, err
	}
	if err := e.limitStart(&nr, keys); err != nil {
		return ref, false, err
	}
	cs, err := create(ctx, nr)
	if errors.Is(err, workflow.ErrKeyConflict) {
		ref.ID = keyHolder(ctx, get, req)
	}
	if err != nil {
		return ref, false, err
	}
	if len(cs) != 1 {
		return ref, false, fmt.Errorf("engine: the backend answered one start with %d runs", len(cs))
	}
	e.wake.notify()
	c := cs[0]
	ref.ID = c.ID
	if !c.Existing {
		return ref, false, nil
	}
	if c.Pruned && nr.Signal != nil {
		return ref, false, fmt.Errorf("%w: run %s", workflow.ErrRunEnded, c.ID)
	}
	if nr.Signal != nil { // the signal goes to the run the key names
		cs, err := e.be.Deliver(ctx, c.ID, *nr.Signal)
		if errors.Is(err, workflow.ErrNotFound) { // it ended, and was pruned already
			err = fmt.Errorf("%w: run %s", workflow.ErrRunEnded, c.ID)
		}
		if err != nil {
			return ref, errors.Is(err, workflow.ErrRunEnded), err
		}
		e.wrote(cs)
	}
	return ref, false, fmt.Errorf("%w: run %s holds the key %q", workflow.ErrExists, c.ID, req.Key)
}

// startKeys are the limit keys of a start: the request's, else a body's
// here.
func (e *Engine) startKeys(req workflow.StartRequest) ([]journal.LimitKey, error) {
	if req.Limits != nil {
		return req.Limits, nil
	}
	if d, ok := e.bodies.toCheck(req.Flow, req.Version); ok {
		return d.LimitKeys(req.Input)
	}
	return nil, nil
}

// limitStart puts a start's limit keys on it. The backend's Create judges
// the SkipWhenFull ones in its own write, after the start's key: a key that
// names a run finds that run, however full its limit is.
func (e *Engine) limitStart(nr *backend.NewRun, keys []journal.LimitKey) error {
	if len(keys) == 0 {
		return nil
	}
	if err := e.need(backend.CapLimits); err != nil {
		return err
	}
	nr.Limits = keys
	return nil
}

// reserved refuses a start field the backend would drop.
func (e *Engine) reserved(req workflow.StartRequest) error {
	switch {
	case req.Queue != "" && !e.Has(backend.CapQueue):
		return backend.Unsupported(backend.CapQueue)
	case req.Priority != 0 && !e.Has(backend.CapPriority):
		return backend.Unsupported(backend.CapPriority)
	case len(req.Labels) > 0 && !e.Has(backend.CapLabels):
		return backend.Unsupported(backend.CapLabels)
	}
	return nil
}

// keyHolder is the run that holds the key of a start refused with
// ErrKeyConflict, read after the refusal: who holds it now, which is a newer run
// than the refusal speaks of when the key changed hands in between. It is ""
// when nobody holds the key any more, or it cannot be read: the start stays refused,
// and names no run.
func keyHolder(ctx context.Context, get getRun, req workflow.StartRequest) workflow.RunID {
	row, err := get(ctx, workflow.RunRef{Flow: req.Flow, Key: req.Key})
	pruned := row.Instance == "" // only a kept key names a pruned run
	if err != nil || row.Status.Ended() && !row.KeepKey && !row.LibraryKey && !pruned {
		return ""
	}
	return row.ID
}

// errSignalTx refuses a start with a signal in the app's transaction.
var errSignalTx = fmt.Errorf("%w: a start with a signal cannot be written in the app's transaction; start it with Start", workflow.ErrMisuse)

// StartTx creates a run inside the app's own transaction, so the run exists only
// if tx commits. Use it when a row of the app and the run that works on it must
// both be saved or neither. Most programs use Tx instead.
//
// The workers cannot see the run before the commit. Call Wake after it, or the
// run waits for the next poll. The errors are those of Start, and also
// ErrUnsupported when the backend has no transactions of the app
// (backend.CapTx), and ErrMisuse for a nil tx or a start with a signal, which
// may have to go to another run, outside tx.
func (e *Engine) StartTx(ctx context.Context, tx *sql.Tx, req workflow.StartRequest) (workflow.RunRef, error) {
	ref := workflow.RunRef{Flow: req.Flow}
	txb, err := backend.As[backend.TxBackend](e.be, backend.CapTx)
	if err != nil {
		return ref, err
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

// Tx is this engine for one transaction of the app: a start on it is written in
// tx (StartTx).
//
//	ref, err := orderFlow.Start(ctx, eng.Tx(tx), in)
//
// Every other method works outside tx. Do not keep it after tx ends.
func (e *Engine) Tx(tx *sql.Tx) workflow.Host { return txHost{Engine: e, tx: tx} }

// txHost is an Engine whose Start is StartTx.
type txHost struct {
	*Engine
	tx *sql.Tx
}

func (h txHost) Start(ctx context.Context, req workflow.StartRequest) (workflow.RunRef, error) {
	return h.Engine.StartTx(ctx, h.tx, req)
}
