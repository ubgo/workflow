package engine

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/internal/lookup"
	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/internal/seal"
	"github.com/ubgo/workflow/journal"
)

// Start implements workflow.Host: it creates the run, or finds the run its
// key names (ErrExists, with that run's ref).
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
	e.wake.Notify()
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
		e.noticeChanges(cs, "")
		e.wake.Notify()
	}
	return ref, false, fmt.Errorf("%w: run %s holds the key %q", workflow.ErrExists, c.ID, req.Key)
}

// keyHolder is the run that holds the key of a start refused with
// ErrKeyConflict, read after the refusal: who holds it now, which is a newer run
// than the refusal speaks of when the key changed hands in between. It is ""
// when nobody holds the key any more, or it cannot be read: the refusal stands,
// and names no run.
func keyHolder(ctx context.Context, get getRun, req workflow.StartRequest) workflow.RunID {
	row, err := get(ctx, workflow.RunRef{Flow: req.Flow, Key: req.Key})
	pruned := row.Instance == "" // only a kept key names a pruned run
	if err != nil || row.Status.Ended() && !row.KeepKey && !row.LibraryKey && !pruned {
		return ""
	}
	return row.ID
}

// newRun is a start as the backend writes it: the input sealed through the
// codec, its fingerprint and the run's ids; origin says whether the library
// made its key and whether it is a dry run's.
func (e *Engine) newRun(ctx context.Context, req workflow.StartRequest, origin seal.Origin, get getRun) (backend.NewRun, error) {
	if req.Flow == "" || len(req.Input) == 0 {
		return backend.NewRun{}, fmt.Errorf("%w: a start needs a flow and an input", workflow.ErrMisuse)
	}
	if err := e.reserved(req); err != nil {
		return backend.NewRun{}, err
	}
	if err := e.startStrands(req.Flow, req.Version); err != nil {
		return backend.NewRun{}, err
	}
	if d, ok := e.bodyOrAny(req.Flow, req.Version); ok {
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
		DueAt:        req.At,
		Queue:        req.Queue,
		Priority:     req.Priority,
		Codec:        codec.Name(),
		KeyHash:      hostkit.KeyHashScheme(codec),
	}
	scheme, err := schemeFor(ctx, get, req.Flow, req.Key, nr.KeyHash)
	if err != nil {
		return backend.NewRun{}, err
	}
	if nr.InputFP, err = hostkit.Fingerprint(ctx, codec, scheme, req.Input); err != nil {
		return backend.NewRun{}, err
	}
	info := journal.CodecInfo{Run: nr.ID, RunKey: req.Key, Flow: req.Flow, Payload: journal.PayloadInput, Labels: req.Labels}
	if nr.Input, err = hostkit.Seal(ctx, codec, info, req.Input); err != nil {
		return backend.NewRun{}, err
	}
	if req.Signal != nil {
		def, _ := e.bodyOrAny(req.Flow, req.Version)
		rec, err := e.signalRecord(ctx, def, journal.CodecInfo{Run: nr.ID, RunKey: req.Key, Flow: req.Flow, Labels: req.Labels}, *req.Signal)
		if err != nil {
			return backend.NewRun{}, err
		}
		nr.Signal = &rec
	}
	return nr, nil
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

// schemeFor is the hash scheme an input is compared under: the scheme of the
// run its key names, else this host's.
func schemeFor(ctx context.Context, get getRun, flow, key, own string) (string, error) {
	if key == "" {
		return own, nil
	}
	row, err := get(ctx, workflow.RunRef{Flow: flow, Key: key})
	switch {
	case errors.Is(err, workflow.ErrNotFound):
		return own, nil
	case err != nil:
		return "", err
	case row.InputFP != "":
		return hostkit.SchemeOf(row.InputFP), nil
	}
	return own, nil
}

// bodyOrAny is the body a version names, else any registered body.
func (e *Engine) bodyOrAny(flow string, version int) (workflow.Definition, bool) {
	if version > 0 {
		if d, ok := e.body(flow, version); ok {
			return d, true
		}
	}
	return e.anyBody(flow)
}

// signalRecord is a delivery as the journal keeps it: checked against def, the
// body the run is for (nil: none is registered here), then sealed. It has no time: the
// signal arrives when the backend keeps it, so the backend stamps it in that
// write, and one that waited for a lock is not early.
//
// Names and delivery ids in the library's own form are refused whether or not a
// body is known: with one, a sender could end a wait for a child, or have the
// real end dropped as a redelivery.
func (e *Engine) signalRecord(ctx context.Context, def workflow.Definition, info journal.CodecInfo, d workflow.Delivery) (journal.Record, error) {
	if strings.HasPrefix(d.Signal, "~") {
		return journal.Record{}, fmt.Errorf("%w: signal %s is the library's own: only it sends it", workflow.ErrMisuse, d.Signal)
	}
	if a, ok := journal.ParseAddress(d.ID); ok && strings.LastIndexByte(a.Key, '~') > 0 { // an address, "~", and what sent it
		return journal.Record{}, fmt.Errorf("%w: delivery id %s has the form of the library's own", workflow.ErrMisuse, d.ID)
	}
	if def != nil {
		if err := def.CheckSignal(d.Signal, d.Payload); err != nil {
			return journal.Record{}, err
		}
	}
	info.Payload = journal.PayloadSignal
	out, err := hostkit.Seal(ctx, e.opt.codec, info, d.Payload)
	if err != nil {
		return journal.Record{}, err
	}
	return journal.Record{ID: d.Signal, Output: out, Codec: e.opt.codec.Name(), Writer: d.Writer, DeliveryID: d.ID}, nil
}

// Deliver implements workflow.Host.
func (e *Engine) Deliver(ctx context.Context, to workflow.RunRef, d workflow.Delivery) error {
	row, err := e.target(ctx, to, "send")
	if err != nil {
		return err
	}
	def, _ := e.body(row.Flow, row.Pin) // never the newest: a kept run takes the names its own body knows
	rec, err := e.signalRecord(ctx, def, journal.CodecInfo{Run: row.ID, RunKey: row.Key, Flow: row.Flow, Labels: row.Labels}, d)
	if err != nil {
		return err
	}
	cs, err := e.be.Deliver(ctx, row.ID, rec)
	if err != nil {
		return err
	}
	e.wake.Notify()
	e.noticeChanges(cs, "")
	return nil
}

// Cancel implements workflow.Host. A key that is not kept is refused (target).
func (e *Engine) Cancel(ctx context.Context, ref workflow.RunRef) error {
	row, err := e.target(ctx, ref, "cancel")
	if err != nil {
		return err
	}
	cs, err := e.be.Cancel(ctx, row.ID)
	if err != nil {
		return err
	}
	e.wake.Notify()
	e.noticeChanges(cs, "") // none for a run its pass holds: that pass ends it and says so
	return nil
}

// target is lookup.Run for what acts on the run or waits for it. A key that
// is not kept is refused: the run the caller means may have ended, and a later
// one may hold its key by now.
func (e *Engine) target(ctx context.Context, ref workflow.RunRef, what string) (backend.RunRow, error) {
	row, err := lookup.Run(ctx, e.be, ref)
	if err == nil && ref.ID == "" && row.Instance == "" { // pruned: its key is kept, its row no longer says so
		return backend.RunRow{}, prunedRun(row)
	}
	if err == nil && ref.ID == "" && !row.KeepKey && !row.LibraryKey {
		return backend.RunRow{}, fmt.Errorf("%w: %s by the key %q, which is not kept, so a later run may hold it by now: use the run's id, or start the run with KeepKey", workflow.ErrMisuse, what, ref.Key)
	}
	return row, err
}

// prunedRun is the answer about a run of which only the kept key is left.
func prunedRun(row backend.RunRow) error {
	return fmt.Errorf("%w: run %s ended as %s, and its history is pruned", workflow.ErrRunEnded, row.ID, row.Status)
}
