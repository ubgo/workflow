// Package memory is an engine.Backend that keeps every run in this process
// (design 6.2): the rules of a run's records are journal.Store's, written
// once; this package adds what a backend owns: the key index, leases that
// end on its clock, the claim, the flow rows with their nodes and versions,
// limits, pauses and schedules. It loses everything when the process ends,
// so it is for tests, tools and single-process apps.
package memory

import (
	"context"
	"strconv"
	"sync"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

// Backend is the in-memory backend. Its zero value is not usable: call New.
type Backend struct {
	clock clock.Clock

	mu     sync.Mutex
	runs   map[workflow.RunID]*journal.RunState
	meta   map[workflow.RunID]*meta
	keys   map[string]workflow.RunID // flow and key: the run that holds the key
	pruned map[workflow.RunID]workflow.RunStatus
	flows  map[string]*flowRow
	limits map[string]*limitRow
	paused map[engine.PauseTarget]bool
	sched  map[string]*engine.ScheduleRow
	store  *journal.Store        // over this table; every call holds mu
	groups map[groupID]*groupRow // WithGroupEnds: the groups kept apart; nil: in the parents
}

// meta is what the backend keeps about a run beside its journal state.
type meta struct {
	leaseEnd time.Time
	node     string
	keepKey  bool
	library  bool
	source   string
	tick     time.Time
	queue    string
	priority int
	limits   []journal.LimitKey
	reserved []journal.LimitKey // the library's own slots it was created with
	held     map[string]bool    // the limit keys whose slot the run holds
	blocked  string             // a full key it waits for
	recheck  time.Time          // when a blocked run is claimed again anyway (Admission.RecheckAt)
	outside  int                // the HeldOutside count of the blocked key at its refusal
	ended    time.Time          // when a key that is not kept was freed
}

// Option sets up a Backend.
type Option func(*Backend)

// WithClock sets the backend's clock; the default is the wall clock.
func WithClock(c clock.Clock) Option { return func(b *Backend) { b.clock = c } }

// New returns an empty backend.
func New(opts ...Option) *Backend {
	b := &Backend{clock: clock.Real{}, runs: map[workflow.RunID]*journal.RunState{}, meta: map[workflow.RunID]*meta{},
		keys: map[string]workflow.RunID{}, pruned: map[workflow.RunID]workflow.RunStatus{}, flows: map[string]*flowRow{},
		limits: map[string]*limitRow{}, paused: map[engine.PauseTarget]bool{}, sched: map[string]*engine.ScheduleRow{}}
	for _, o := range opts {
		o(b)
	}
	var t journal.Table = table{b}
	if b.groups != nil {
		t = groupTable{table{b}}
	}
	b.store = journal.NewStore(t, journal.StoreOptions{Now: b.clock.Now})
	return b
}

// table is the journal.Table of the store: the run map. Every caller already
// holds the backend's lock.
type table struct{ b *Backend }

func (t table) Update(_ context.Context, fn func(journal.Tx) error) error { return fn(t) }

func (t table) Run(id journal.RunID) (*journal.RunState, error) { return t.b.runs[id], nil }

func (t table) Create(st *journal.RunState) error {
	t.b.runs[st.Run] = st
	if t.b.meta[st.Run] == nil {
		t.b.meta[st.Run] = &meta{}
	}
	return nil
}

// locked runs fn under the backend's lock.
func (b *Backend) locked(fn func() error) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	return fn()
}

// Now implements engine.Backend.
func (b *Backend) Now(context.Context) (time.Time, error) { return b.clock.Now(), nil }

// Snapshot implements journal.Journal.
func (b *Backend) Snapshot(ctx context.Context, run workflow.RunID) (s journal.Snapshot, err error) {
	err = b.locked(func() error { s, err = b.store.Snapshot(ctx, run); return err })
	return s, err
}

// Put implements journal.Journal.
func (b *Backend) Put(ctx context.Context, run workflow.RunID, lease journal.Lease, recs ...journal.Record) error {
	return b.locked(func() error { return b.store.Put(ctx, run, lease, recs...) })
}

// Reset implements journal.Journal: it ends the operator lease, and the run
// wins its limit slots again at its next claim.
func (b *Backend) Reset(ctx context.Context, run workflow.RunID, lease journal.Lease, req journal.ResetRequest) (cs []journal.Change, err error) {
	err = b.locked(func() error {
		if cs, err = b.store.Reset(ctx, run, lease, req); err != nil {
			return err
		}
		b.release(run, false)
		b.meta[run].leaseEnd = time.Time{}
		return nil
	})
	return cs, err
}

// Deliver implements journal.Journal.
func (b *Backend) Deliver(ctx context.Context, run workflow.RunID, sig journal.Record) (cs []journal.Change, err error) {
	err = b.locked(func() error {
		if sig.At.IsZero() {
			sig.At = b.clock.Now()
		}
		cs, err = b.store.Deliver(ctx, run, sig)
		return err
	})
	return cs, err
}

// Input implements journal.Journal.
func (b *Backend) Input(ctx context.Context, run workflow.RunID, key string) (in []byte, err error) {
	err = b.locked(func() error { in, err = b.store.Input(ctx, run, key); return err })
	return in, err
}

// View implements engine.Viewer.
func (b *Backend) View(ctx context.Context, run workflow.RunID) (v journal.View, err error) {
	err = b.locked(func() error { v, err = b.store.View(ctx, run); return err })
	return v, err
}

// leased reports whether lease is the run's current one.
func leased(st *journal.RunState, lease journal.Lease) bool {
	return lease.Token != "" && strconv.Itoa(st.Token) == lease.Token
}

// keyOf is the key index's key.
func keyOf(flow, key string) string { return flow + "\x00" + key }

// row is a run's RunRow.
func (b *Backend) row(st *journal.RunState) engine.RunRow {
	m := b.meta[st.Run]
	r := engine.RunRow{ID: st.Run, Flow: st.Flow, Key: st.Key, Status: st.Status, Pin: st.Pin, Version: st.Version, PrevPin: st.PrevPin,
		InputFP: st.StartFP, KeyHash: st.KeyHash, FirstInstance: st.FirstInstance, Instance: st.Instance, Generation: st.Generation,
		Attempt: st.Attempt, Dry: st.Dry, Labels: st.Labels, DueAt: st.DueAt, CancelAsked: st.CancelAsked, BodyTries: st.BodyTries,
		BodyDefinite: st.BodyDefinite, Declines: st.Declines, NeedsKey: st.NeedsKey, Waits: st.Waits, Parent: st.Parent,
		Output: st.Output, OutputCodec: st.OutputCodec, Err: st.Err, Progress: st.Progress, Records: len(st.Calls) + len(st.Signals),
		Created: st.Created, Ended: st.Ended, ChangedBy: st.ChangedBy}
	if m != nil {
		r.KeepKey, r.LibraryKey, r.Tick, r.Queue, r.Priority, r.Source = m.keepKey, m.library, m.tick, m.queue, m.priority, m.source
		if st.Status == journal.RunRunning {
			r.LeaseEnd, r.Node = m.leaseEnd, m.node
		}
	}
	return r
}

// Has implements engine.Abilities: every optional ability this package has,
// and the reserved fields it keeps.
func (b *Backend) Has(c engine.Capability) bool {
	switch c {
	case engine.CapQueue, engine.CapPriority, engine.CapLabels:
		return true
	}
	return engine.Implements(b, c)
}

var (
	_ engine.Backend       = (*Backend)(nil)
	_ engine.Lister        = (*Backend)(nil)
	_ engine.Mover         = (*Backend)(nil)
	_ engine.Viewer        = (*Backend)(nil)
	_ engine.Limiter       = (*Backend)(nil)
	_ engine.Scheduler     = (*Backend)(nil)
	_ engine.Pauser        = (*Backend)(nil)
	_ engine.Querier       = (*Backend)(nil)
	_ engine.FlowVersioner = (*Backend)(nil)
	_ engine.BulkMover     = (*Backend)(nil)
	_ engine.Pruner        = (*Backend)(nil)
)
