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

	mu     sync.Mutex
	runs   map[workflow.RunID]*journal.RunState
	meta   map[workflow.RunID]*meta
	keys   map[string]workflow.RunID    // flow and key: the run that holds the key
	pruned map[workflow.RunID]prunedRun // the kept keys' runs that are gone
	lent   map[string]workflow.RunID    // by key: a run an operator holds, whose key it has only while that lease lasts
	flows  map[string]*flowRow
	limits map[string]*limitRow
	paused map[backend.PauseTarget]bool
	sched  map[string]*backend.ScheduleRow
	store  *journal.Store        // over this table; every call holds mu
	groups map[groupID]*groupRow // WithGroupEnds: the groups kept apart; nil: in the parents

	made    int64                   // the runs made so far
	touched map[workflow.RunID]bool // the runs the current write of the store reads or changes
	undo    *undoLog                // a Create of several runs: what it found
}

// Option is an option of New.
type Option interface{ memoryOpt(*Backend) }

type optionFunc func(*Backend)

func (f optionFunc) memoryOpt(b *Backend) { f(b) }

// WithClock sets the backend's clock; the default is the wall clock.
func WithClock(c clock.Clock) Option {
	return optionFunc(func(b *Backend) { b.clock = c })
}

// New returns an empty backend. A nil option is passed over.
func New(opts ...Option) *Backend {
	b := &Backend{clock: clock.Real{}, runs: map[workflow.RunID]*journal.RunState{}, meta: map[workflow.RunID]*meta{},
		keys: map[string]workflow.RunID{}, pruned: map[workflow.RunID]prunedRun{}, lent: map[string]workflow.RunID{}, flows: map[string]*flowRow{},
		limits: map[string]*limitRow{}, paused: map[backend.PauseTarget]bool{}, sched: map[string]*backend.ScheduleRow{}, touched: map[workflow.RunID]bool{}}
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

// locked runs fn under the backend's lock.
func (b *Backend) locked(fn func() error) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	return fn()
}

// Now implements backend.Backend.
func (b *Backend) Now(context.Context) (time.Time, error) { return b.clock.Now(), nil }

// Snapshot implements journal.Journal.
func (b *Backend) Snapshot(ctx context.Context, run workflow.RunID) (s journal.Snapshot, err error) {
	err = b.locked(func() error { s, err = b.store.Snapshot(ctx, run); s = clone(s); return err })
	return s, err
}

// Put implements journal.Journal.
func (b *Backend) Put(ctx context.Context, run workflow.RunID, lease journal.Lease, recs ...journal.Record) error {
	return b.locked(func() error {
		if err := b.fence(run, lease); err != nil {
			return err
		}
		return b.store.Put(ctx, run, lease, clone(recs)...)
	})
}

// Reset implements journal.Journal: it ends the operator lease, and the run
// wins its limit slots again at its next claim.
func (b *Backend) Reset(ctx context.Context, run workflow.RunID, lease journal.Lease, req journal.ResetRequest) (cs []journal.Change, err error) {
	err = b.locked(func() error {
		if err := b.fence(run, lease); err != nil {
			return err
		}
		if cs, err = b.store.Reset(ctx, run, lease, clone(req)); err != nil {
			return err
		}
		b.release(run, false)
		b.meta[run].leaseEnd = time.Time{}
		if st := b.runs[run]; st.Key != "" { // a done run takes its key back for good
			b.keys[keyOf(st.Flow, st.Key)] = run
		}
		return nil
	})
	return clone(cs), err
}

// Deliver implements journal.Journal.
func (b *Backend) Deliver(ctx context.Context, run workflow.RunID, sig journal.Record) (cs []journal.Change, err error) {
	err = b.locked(func() error {
		if sig.At.IsZero() {
			sig.At = b.clock.Now()
		}
		cs, err = b.store.Deliver(ctx, run, clone(sig))
		return err
	})
	return clone(cs), err
}

// Input implements journal.Journal.
func (b *Backend) Input(ctx context.Context, run workflow.RunID, key string) (in []byte, err error) {
	err = b.locked(func() error { in, err = b.store.Input(ctx, run, key); in = clone(in); return err })
	return in, err
}

// View implements backend.Viewer.
func (b *Backend) View(ctx context.Context, run workflow.RunID) (v journal.View, err error) {
	err = b.locked(func() error { v, err = b.store.View(ctx, run); v = clone(v); return err })
	return v, err
}

// Has implements backend.Abilities: every optional ability this package has,
// and the reserved fields it keeps.
func (b *Backend) Has(c backend.Capability) bool {
	switch c {
	case backend.CapQueue, backend.CapPriority, backend.CapLabels:
		return true
	}
	return backend.Implements(b, c)
}

var (
	_ backend.Backend       = (*Backend)(nil)
	_ backend.Lister        = (*Backend)(nil)
	_ backend.Mover         = (*Backend)(nil)
	_ backend.Viewer        = (*Backend)(nil)
	_ backend.Limiter       = (*Backend)(nil)
	_ backend.Scheduler     = (*Backend)(nil)
	_ backend.Pauser        = (*Backend)(nil)
	_ backend.Querier       = (*Backend)(nil)
	_ backend.FlowVersioner = (*Backend)(nil)
	_ backend.BulkMover     = (*Backend)(nil)
	_ backend.Pruner        = (*Backend)(nil)
)
