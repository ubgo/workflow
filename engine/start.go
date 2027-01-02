package engine

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/internal/seal"
	"github.com/ubgo/workflow/journal"
)

// Start creates a run and returns its ref. Most programs call Start of the flow
// instead, which encodes the input and calls this one.
//
// When the key already names a run, it returns that run's ref with ErrExists,
// after it sent the signal of the request, if there is one, to that run. When that
// run was started with another input it returns ErrKeyConflict, and when it has
// ended, keeps its key and cannot take the signal, ErrRunEnded. The other errors:
//
//   - ErrSkipped: a limit with SkipWhenFull is full.
//   - ErrWouldStrand: the version is older than the bodies here and none of them
//     serves it.
//   - ErrUnsupported: a queue, priority, label or limit on a backend without it; or
//     a start through a Ref of a flow that no worker has served yet, when the Ref
//     names no version, or of a version whose limit has SkipWhenFull, which only
//     the flow's code can judge.
//   - ErrMisuse: the request is not complete, or ctx is a flow's own Ctx.
//   - ErrUnknownSignal: the body here does not accept the signal.
//   - The error of the flow's body here for an input it cannot read, that of a
//     start interceptor that refused the start, and those of the codec, of the
//     flow's LimitBy function and of the backend.
func (e *Engine) Start(ctx context.Context, req workflow.StartRequest) (workflow.RunRef, error) {
	if err := hostkit.HostCall(ctx, "Start"); err != nil {
		return workflow.RunRef{Flow: req.Flow}, err
	}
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

// startAgain is how often a start is made again because the run that held its key ended
// before the signal reached it, or before its input was compared (refusedStart).
const startAgain = 3

// startWith builds the run and writes it with create: the backend's Create,
// or its StartTx in the app's transaction; get is the read that belongs to it,
// Get or GetTx: a start in the app's transaction reads nothing beside it.
// origin is the one taken at entry.
//
// The signal of a start whose key is held goes to that run in a second write.
// When the run ended between the two, it kept nothing of the signal, and the
// start is made again: the key is free now, unless it is kept, which the same
// run holding it again says. So is one whose input could not be compared before
// the run ended (refusedStart).
func (e *Engine) startWith(ctx context.Context, req workflow.StartRequest, origin seal.Origin, get getRun, create createRun) (workflow.RunRef, error) {
	var ended workflow.RunID
	for again := 0; ; again++ {
		ref, late, err := e.startOnce(ctx, req, origin, get, create)
		if !late || ref.ID != "" && ref.ID == ended || again == startAgain {
			return ref, err
		}
		ended = ref.ID
	}
}

// startOnce is one round of startWith. late says that the run that held the
// key had ended when the signal came to it, which err says too, or when its
// input was to be compared.
func (e *Engine) startOnce(
	ctx context.Context, req workflow.StartRequest, origin seal.Origin, get getRun, create createRun,
) (ref workflow.RunRef, late bool, err error) {
	ref = workflow.RunRef{Flow: req.Flow}
	nr, err := e.newRun(ctx, req, origin)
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
		c, free, err := e.refusedStart(ctx, get, nr, req.Input, err)
		if ref.ID = c.ID; free {
			return ref, true, cmp.Or(err, existsError(c.ID, req.Key))
		}
		if err != nil {
			return ref, false, err
		}
		cs = []backend.Created{c}
	} else if err != nil {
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
	if req.Signal != nil {
		if err := e.signalHolder(ctx, c, nr.LibraryKey, *req.Signal); err != nil {
			return ref, !c.Pruned && errors.Is(err, workflow.ErrRunEnded), err
		}
	}
	return ref, false, existsError(c.ID, req.Key)
}

// signalHolder gives the signal of a start to the run c that has its key already. The
// signal is sealed again, for that run and with its labels, since a codec may bind what it
// seals to them. A run that is pruned takes none, which is ErrRunEnded; but when a call
// made the key (byCall), its earlier try wrote the signal with the run.
func (e *Engine) signalHolder(ctx context.Context, c backend.Created, byCall bool, d workflow.Delivery) error {
	err := workflow.ErrNotFound
	if !c.Pruned {
		var row backend.RunRow
		if row, err = e.be.Get(ctx, workflow.RunRef{ID: c.ID}); err == nil {
			err = e.deliver(ctx, row, d)
		}
	}
	switch {
	case !errors.Is(err, workflow.ErrNotFound):
		return err
	case byCall:
		return nil
	}
	return fmt.Errorf("%w: run %s", workflow.ErrRunEnded, c.ID)
}

func existsError(id workflow.RunID, key string) error {
	return fmt.Errorf("%w: run %s holds the key %q", workflow.ErrExists, id, key)
}

// startKeys are the limit keys of a start: the request's, else a body's
// here.
func (e *Engine) startKeys(req workflow.StartRequest) ([]journal.LimitKey, error) {
	if req.Limits != nil { // an interceptor or a caller of Engine.Start may have set them
		for _, k := range req.Limits {
			if err := hostkit.CheckLimitKey(k.Key); err != nil {
				return nil, err
			}
		}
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

// reserved refuses a start field the backend would drop, or could not keep: an
// interceptor and a caller of Engine.Start set the fields without the options.
func (e *Engine) reserved(req workflow.StartRequest) error {
	switch {
	case req.Queue != "" && !e.Has(backend.CapQueue):
		return backend.Unsupported(backend.CapQueue)
	case req.Priority != 0 && !e.Has(backend.CapPriority):
		return backend.Unsupported(backend.CapPriority)
	case len(req.Labels) > 0 && !e.Has(backend.CapLabels):
		return backend.Unsupported(backend.CapLabels)
	}
	return cmp.Or(hostkit.CheckQueue(req.Queue), hostkit.CheckPriority(req.Priority), hostkit.CheckStartTime(req.At),
		hostkit.CheckLabels(req.Labels), hostkit.CheckText("the source", req.Source))
}

// checkKey refuses a run key as the option Key does, since an interceptor and a
// caller of Engine.Start set it without the option. In a start inside a call the
// library made the key, in a form of its own that Key refuses, so only what a
// backend could not keep is refused there.
func checkKey(key string, origin seal.Origin) error {
	switch {
	case key == "":
		return nil
	case origin.FromLibrary():
		return hostkit.CheckText("the run key", key)
	}
	return hostkit.CheckRunKey(key)
}

// holdsKey reports whether the run that Get answered for a key holds it. When nobody
// does, Get answers the last run that ended and gave the key up, which has no say in the
// next start of it.
func holdsKey(row backend.RunRow) bool {
	return !row.Status.Ended() || row.KeepKey || row.LibraryKey || row.Instance == "" // "": pruned, and only a kept key names such a run
}

// refusedStart looks again at a start that create refused with ErrKeyConflict (refused). A
// backend compares two fingerprints as text, and while an app changes its hash key that of the
// run with the key may be under the other one. So this makes the fingerprint of the input
// under the scheme of that run too, and when the two are equal it answers the run as
// create would have. No run is made under the scheme of another one: a retired hash key
// would live on in it, and nothing would say so.
//
// The run is read after the refusal, so it is the one that has the key now. free says that
// it gave the key up by then: the start may be made again. When the refusal stays, the ID is
// that of the run that holds the key, or "" when none does. A read that fails is the error
// of the start: the refusal is final for a caller, and nobody knows yet whether it is right.
func (e *Engine) refusedStart(
	ctx context.Context, get getRun, nr backend.NewRun, input []byte, refused error,
) (c backend.Created, free bool, err error) {
	row, err := get(ctx, workflow.RunRef{Flow: nr.Flow, Key: nr.Key})
	switch {
	case errors.Is(err, workflow.ErrNotFound): // it ended, and was pruned already
		return backend.Created{}, true, refused
	case err != nil:
		return backend.Created{}, false, fmt.Errorf("engine: read the run that has the key %q: %w", nr.Key, err)
	}
	c = backend.Created{ID: row.ID, Existing: true, Status: row.Status, Pruned: row.Instance == ""}
	holds := holdsKey(row)
	fp := nr.InputFP
	if scheme := hostkit.SchemeOf(row.InputFP); row.InputFP != "" && scheme != hostkit.SchemeOf(fp) {
		if fp, err = hostkit.Fingerprint(ctx, e.opt.codec, scheme, input); err != nil {
			return c, !holds, err
		}
	}
	if fp == row.InputFP {
		return c, !holds, nil
	}
	if !holds {
		c.ID = ""
	}
	return c, false, refused
}

// errSignalTx refuses a start with a signal in the app's transaction.
var errSignalTx = fmt.Errorf("%w: a start with a signal cannot be written in the app's transaction; start it with Start", workflow.ErrMisuse)

// StartTx creates a run inside the app's own transaction, so the run exists only
// if tx commits. Use it when a row of the app and the run that works on it must
// both be saved or neither. Most programs use Tx instead.
//
// The workers cannot see the run before the commit. Call Wake after it, or the
// run waits for the next poll. No observer hears that the run was created (Observe),
// since tx may still be undone. After ErrExists or ErrKeyConflict nothing was
// written, and tx can go on. The errors are those of Start, and also
// ErrUnsupported when the backend has no transactions of the app
// (backend.CapTx), and ErrMisuse for a nil tx or a start with a signal, which
// may have to go to another run, outside tx.
func (e *Engine) StartTx(ctx context.Context, tx *sql.Tx, req workflow.StartRequest) (workflow.RunRef, error) {
	if err := hostkit.HostCall(ctx, "StartTx"); err != nil {
		return workflow.RunRef{Flow: req.Flow}, err
	}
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
//	run, err := orderFlow.Start(ctx, eng.Tx(tx), in)
//
// The run has its id at once, in run.Ref().ID, so a row of the app can keep it in the
// same transaction.
//
// After ErrExists or ErrKeyConflict nothing was written, and tx can go on.
//
// It may be used in an action too, with a tx that begins and commits inside that call (in a
// Run function a reset starts a second run, see [workflow.Flow.Start]). When the answer of
// the commit is lost, the call runs again and the start finds the run of the first time, and
// your own rows are there as well. A start with a Key says so with ErrExists; one without
// returns that run and no error, as if it had made it. When tx is rolled back, begin a new
// one in the same action and start again: that is one run too. An action that was given the
// run already and did not hear of the commit gets ErrExists with it, and is done.
//
// Every other method works outside tx. Do not keep it after tx ends. A Send after the
// commit is lost when the process dies between the two. So let the flow read your row when
// its wait is over, or start in tx a small flow that sends.
func (e *Engine) Tx(tx *sql.Tx) workflow.Host { return txHost{Engine: e, tx: tx} }

// txHost is an Engine whose Start is StartTx.
type txHost struct {
	*Engine
	tx *sql.Tx
}

func (h txHost) Start(ctx context.Context, req workflow.StartRequest) (workflow.RunRef, error) {
	return h.Engine.StartTx(ctx, h.tx, req)
}

// newRun is a start as the backend writes it: the input sealed through the
// codec, its fingerprint and the run's ids; origin says whether the library
// made its key and whether it is a dry run's.
func (e *Engine) newRun(ctx context.Context, req workflow.StartRequest, origin seal.Origin) (backend.NewRun, error) {
	if req.Flow == "" || len(req.Input) == 0 {
		return backend.NewRun{}, fmt.Errorf("%w: a start needs a flow and an input", workflow.ErrMisuse)
	}
	if err := cmp.Or(hostkit.CheckFlowName(req.Flow), e.reserved(req), checkKey(req.Key, origin), hostkit.CheckCodec(e.opt.codec)); err != nil {
		return backend.NewRun{}, err
	}
	if err := e.startStrands(req.Flow, req.Version); err != nil {
		return backend.NewRun{}, err
	}
	if d, ok := e.bodies.toCheck(req.Flow, req.Version); ok {
		if err := d.CheckInput(req.Input); err != nil {
			return backend.NewRun{}, err
		}
	}
	codec := e.opt.codec
	id := journal.RunID(origin.Run())
	if id == "" {
		id = journal.NewRunID()
	}
	nr := backend.NewRun{
		ID:           id,
		Flow:         req.Flow,
		Key:          req.Key,
		KeepKey:      req.KeepKey,
		Instance:     journal.NewInstanceID(),
		LibraryKey:   origin.FromLibrary(),
		MadeBy:       workflow.RunID(origin.MadeBy()),
		Writer:       req.Writer,
		Version:      req.Version,
		FlowDefaults: req.FlowDefaults,
		Dry:          origin.Dry(),
		Labels:       req.Labels,
		Source:       req.Source,
		DueAt:        req.At.UTC(), // a zone of its own could make the year one that no store keeps
		Queue:        req.Queue,
		Priority:     req.Priority,
		Codec:        codec.Name(),
		KeyHash:      hostkit.KeyHashScheme(codec),
	}
	var err error
	if nr.InputFP, err = hostkit.Fingerprint(ctx, codec, nr.KeyHash, req.Input); err != nil {
		return backend.NewRun{}, err
	}
	if err := e.sealInput(ctx, &nr, req.Input); err != nil {
		return backend.NewRun{}, err
	}
	if req.Signal != nil {
		def, _ := e.bodies.toCheck(req.Flow, req.Version)
		rec, err := e.signalRecord(ctx, def, journal.CodecInfo{Run: nr.ID, RunKey: req.Key, Flow: req.Flow, Labels: req.Labels}, *req.Signal)
		if err != nil {
			return backend.NewRun{}, err
		}
		nr.Signal = &rec
	}
	return nr, nil
}

// sealInput puts input on nr as the codec writes it. It comes after the
// interceptors, since a codec may pick its key by the labels they settled; the
// fingerprint needs no label and is made before them.
func (e *Engine) sealInput(ctx context.Context, nr *backend.NewRun, input []byte) (err error) {
	info := journal.CodecInfo{Run: nr.ID, RunKey: nr.Key, Flow: nr.Flow, Payload: journal.PayloadInput, Labels: nr.Labels}
	nr.Input, err = hostkit.Seal(ctx, e.opt.codec, info, input)
	return err
}

// errStartPanicked is what a second entry of next gets when the first one
// panicked.
var errStartPanicked = errors.New("engine: the start panicked")

// originOf is who built a direct start: the library only when ctx carries
// its mark for this very flow, key and input (a start made inside a call).
// It is taken once, at entry.
func originOf(ctx context.Context, req workflow.StartRequest) seal.Origin {
	return seal.TakeStart(ctx, req.Flow, req.Key, req.Input).As(seal.TakeRun(ctx))
}

// intercepted runs req through the start interceptors, then last. origin is
// the one the host took at entry: each interceptor reads it through
// workflow.StartOrigin, from a ctx the chain sets again at every layer, and
// last is handed it from here, never from a ctx or a request, so nothing an
// interceptor saves, wraps or rebuilds changes who the host says built the
// start. last is entered once: an interceptor that calls next again gets the
// first entry's ref and error back, so a re-entry never creates a second run
// (the first may have been written even when it reported an error).
//
// When the interceptors answer no run id and no error, last's own answer counts if it was
// entered: its run is there. If it was not, nothing started and that is ErrMisuse, also
// for a next that is called later. After an error it is not so: the start is refused, and
// an interceptor that calls next later all the same makes the run.
func (e *Engine) intercepted(
	ctx context.Context, req workflow.StartRequest, origin seal.Origin,
	last func(context.Context, workflow.StartRequest, seal.Origin) (workflow.RunRef, error),
) (workflow.RunRef, error) {
	var (
		once sync.Once // an interceptor may call next from two goroutines
		ref  workflow.RunRef
		err  error
	)
	next := func(ctx context.Context, r workflow.StartRequest) (workflow.RunRef, error) {
		once.Do(func() {
			err = errStartPanicked // stays when last panics: a re-entry never reads a success
			ref, err = last(ctx, r, origin)
		})
		return ref, err
	}
	for i := len(e.opt.startIntercept) - 1; i >= 0; i-- {
		f, inner := e.opt.startIntercept[i], next
		next = func(ctx context.Context, r workflow.StartRequest) (ref workflow.RunRef, err error) {
			apartIn(ctx, func() { ref, err = f(seal.WithOrigin(ctx, origin), r, inner) }) // a Start in a Run is on a goroutine of the pass
			return ref, err
		}
	}
	if out, oerr := next(ctx, req); oerr != nil || out.ID != "" {
		return out, oerr
	}
	once.Do(func() {
		ref = workflow.RunRef{Flow: req.Flow}
		err = fmt.Errorf("%w: a StartInterceptor returned no run and no error without calling next for a start of %s: to refuse it, return an error",
			workflow.ErrMisuse, req.Flow)
	})
	return ref, err
}

// madeRequest is what the interceptors see of a run the library makes, a child
// or a tick, whose NewRun is there before them.
func madeRequest(nr *backend.NewRun, input []byte) workflow.StartRequest {
	return workflow.StartRequest{
		Flow:         nr.Flow,
		Version:      nr.Version,
		Input:        input,
		Writer:       nr.Writer,
		Key:          nr.Key,
		At:           nr.DueAt,
		Queue:        nr.Queue,
		Priority:     nr.Priority,
		Labels:       nr.Labels,
		Source:       nr.Source,
		Limits:       nr.Limits,
		FlowDefaults: nr.FlowDefaults,
	}
}

// interceptMade passes such a run through the interceptors as req, puts what
// they may change on nr, and then calls create, which answers the run's id. A
// panic is an error that wraps errPanicked. reached says that create was
// called; err is what the outermost interceptor returned, which need not be
// what create did.
func (e *Engine) interceptMade(
	ctx context.Context, nr *backend.NewRun, req workflow.StartRequest, create func(context.Context) (workflow.RunID, error),
) (reached bool, err error) {
	err = guard("StartInterceptor", func() error {
		// the library made the key, so a source guard lets the run pass
		_, err := e.intercepted(ctx, req, seal.Library(nr.Dry), func(ctx context.Context, r workflow.StartRequest, _ seal.Origin) (workflow.RunRef, error) {
			if err := e.reserved(r); err != nil {
				return workflow.RunRef{}, err
			}
			reached = true
			nr.Labels, nr.Source, nr.Queue, nr.Priority = r.Labels, r.Source, r.Queue, r.Priority
			id, err := create(ctx)
			return workflow.RunRef{Flow: nr.Flow, ID: id}, err
		})
		return err
	})
	return reached, err
}
