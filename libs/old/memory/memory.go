package memory

import (
	"context"
	"sync"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// Backend is the in-memory backend. Its zero value is not usable: call New.
type Backend struct {
	clock clock.Clock

	mu    sync.Mutex // held by every exported method; the others expect it held
	store *journal.Store
	runs  map[workflow.RunID]*journal.RunState
	meta  map[workflow.RunID]*meta // one for each run of runs

	// keys has, by keyOf, the last run a key named: whether that run still holds
	// the key is for holder to say.
	keys map[string]workflow.RunID
	// pruned has the runs that are gone and whose key is kept.
	pruned map[workflow.RunID]prunedRun
	// lent has, by keyOf, a run an operator holds: it has its key back only while
	// that lease lasts.
	lent map[string]workflow.RunID

	flows  map[string]*flowRow
	limits map[string]*limitRow
	paused map[backend.PauseTarget]bool
	sched  map[string]*backend.ScheduleRow // by keyOf

	// groups has the groups kept apart from their parents (WithGroupEnds); nil
	// when the parents keep them.
	groups map[groupID]*groupRow

	made    int64                   // the runs made so far
	touched map[workflow.RunID]bool // the runs the current write of the store reads or changes
	undo    *undoLog                // what a Create of several runs found; nil outside one
}

// Option is a setting of New: WithClock or WithGroupEnds.
type Option interface{ memoryOpt(*Backend) }

// optionFunc makes an Option of a function.
type optionFunc func(*Backend)

func (f optionFunc) memoryOpt(b *Backend) { f(b) }

// WithClock sets the clock that lease ends, due times and every time the
// backend writes come from; the default is the wall clock. Give a test a
// clock.Fake, so a lease or a delay ends when the test says so, and give the
// engine the same one. nil keeps the wall clock.
func WithClock(c clock.Clock) Option {
	return optionFunc(func(b *Backend) {
		if c != nil {
			b.clock = c
		}
	})
}

// New returns an empty backend. Two backends share nothing: a run is known
// only to the one it was started on, so the engine that starts runs and the
// one that works on them need the same Backend. A nil option is passed over.
func New(opts ...Option) *Backend {
	b := &Backend{
		clock:   clock.Real{},
		runs:    map[workflow.RunID]*journal.RunState{},
		meta:    map[workflow.RunID]*meta{},
		keys:    map[string]workflow.RunID{},
		pruned:  map[workflow.RunID]prunedRun{},
		lent:    map[string]workflow.RunID{},
		flows:   map[string]*flowRow{},
		limits:  map[string]*limitRow{},
		paused:  map[backend.PauseTarget]bool{},
		sched:   map[string]*backend.ScheduleRow{},
		touched: map[workflow.RunID]bool{},
	}
	for _, o := range opts {
		if o != nil {
			o.memoryOpt(b)
		}
	}
	var t journal.Table = table{b}
	if b.groups != nil {
		t = groupTable{table{b}}
	}
	b.store = journal.NewStore(t, journal.StoreOptions{Now: b.clock.Now})
	return b
}

// Now implements backend.Backend: the time of the clock New was given. It
// never fails.
func (b *Backend) Now(context.Context) (time.Time, error) { return b.clock.Now(), nil }

// Snapshot implements journal.Journal: the current records of a run, its kept
// signals and its decline counts. A run that is not there, or is pruned, is
// ErrNotFound.
func (b *Backend) Snapshot(ctx context.Context, run workflow.RunID) (journal.Snapshot, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	s, err := b.store.Snapshot(ctx, run)
	return clone(s), err
}

// Put implements journal.Journal: it saves the records of a pass, all or none.
// Under any lease but the run's current one it is ErrLeaseLost and saves
// nothing.
func (b *Backend) Put(ctx context.Context, run workflow.RunID, lease journal.Lease, recs ...journal.Record) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.fence(run, lease); err != nil {
		return err
	}
	return b.store.Put(ctx, run, lease, clone(recs)...)
}

// Reset implements journal.Journal: it starts the next attempt of a run an
// operator holds (AcquireForOperator). It ends the operator's lease, and the
// run wins its limit slots again at its next claim. An error means that
// nothing changed; ErrLeaseLost: the operator's time was up.
func (b *Backend) Reset(ctx context.Context, run workflow.RunID, lease journal.Lease, req journal.ResetRequest) ([]journal.Change, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	req.Now = b.clock.Now() // the time of the write, as in Settle
	return b.reset(ctx, run, lease, req)
}

// reset is Reset at the time that req has, for a caller that holds the lock.
func (b *Backend) reset(ctx context.Context, run workflow.RunID, lease journal.Lease, req journal.ResetRequest) ([]journal.Change, error) {
	if err := b.fence(run, lease); err != nil {
		return nil, err
	}
	cs, err := b.store.Reset(ctx, run, lease, clone(req))
	if err != nil {
		return clone(cs), err
	}
	b.release(run, false)
	b.meta[run].leaseEnd = time.Time{}
	if st := b.runs[run]; st.Key != "" { // a done run takes its key back for good
		b.keys[keyOf(st.Flow, st.Key)] = run
	}
	return clone(cs), nil
}

// Deliver implements journal.Journal: it keeps a signal and wakes the run. A
// signal without a time gets the backend's. It needs no lease. A run that has
// ended takes no signal of a caller (ErrRunEnded).
func (b *Backend) Deliver(ctx context.Context, run workflow.RunID, sig journal.Record) ([]journal.Change, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if sig.At.IsZero() {
		sig.At = b.clock.Now()
	}
	cs, err := b.store.Deliver(ctx, run, clone(sig))
	return clone(cs), err
}

// Input implements journal.Journal: the saved input of one record of the run's
// current attempt; ErrNotFound without the run or the record.
func (b *Backend) Input(ctx context.Context, run workflow.RunID, key string) ([]byte, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	in, err := b.store.Input(ctx, run, key)
	return clone(in), err
}

// View implements backend.Viewer: a whole run with its history, to show it or
// to test what it did. A pruned run is ErrNotFound.
func (b *Backend) View(ctx context.Context, run workflow.RunID) (journal.View, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	v, err := b.store.View(ctx, run)
	return clone(v), err
}

// Has implements backend.Abilities. The backend has every ability whose
// methods it has, and keeps the fields that have no method: a run's queue,
// priority and labels. It has neither a transaction (CapTx) nor a notifier
// (CapNotify).
func (b *Backend) Has(c backend.Capability) bool {
	switch c {
	case backend.CapQueue, backend.CapPriority, backend.CapLabels:
		return true
	}
	return backend.Implements(b, c)
}

// What the types of this package implement. A method that no longer fits its
// interface would turn an ability off without a word, so each is named here.
var (
	_ backend.Backend       = (*Backend)(nil)
	_ backend.Abilities     = (*Backend)(nil)
	_ backend.FeatureLister = (*Backend)(nil)
	_ backend.Lister        = (*Backend)(nil)
	_ backend.Mover         = (*Backend)(nil)
	_ backend.BulkMover     = (*Backend)(nil)
	_ backend.Viewer        = (*Backend)(nil)
	_ backend.Querier       = (*Backend)(nil)
	_ backend.NodeKeeper    = (*Backend)(nil)
	_ backend.FlowVersioner = (*Backend)(nil)
	_ backend.NeedLister    = (*Backend)(nil)
	_ backend.Limiter       = (*Backend)(nil)
	_ backend.Pauser        = (*Backend)(nil)
	_ backend.Pruner        = (*Backend)(nil)
	_ backend.Scheduler     = (*Backend)(nil)

	_ journal.InlineStore = inlineStore{}
	_ journal.Table       = table{}
	_ journal.Tx          = table{}
	_ journal.GroupTx     = groupTable{}
	_ journal.PrunedTx    = groupTable{}
)
