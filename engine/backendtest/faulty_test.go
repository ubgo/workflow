package backendtest_test

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// on is what a fault changes: an argument before a call, an answer after it,
// or a whole method. A nil field changes nothing.
type on struct {
	// before the call
	newRun    func(*backend.NewRun)
	request   func(*backend.ClaimRequest)
	settled   func(*journal.Settlement)
	resetting func(*journal.ResetRequest)
	signal    func(*journal.Record)
	admission func(*backend.Admission)
	query     func(*backend.RunQuery)
	schedule  func(*backend.ScheduleRow)
	op        func(*backend.FlowVersionOp)

	// after it
	created  func(*backend.Created)
	claimed  func(*backend.Claimed)
	row      func(*backend.RunRow) // of Get, Query and Claim
	snapshot func(*journal.Snapshot)
	view     func(*journal.View)
	page     func(*backend.RunPage)
	count    func(*backend.VersionCount)
	versions func(*backend.FlowVersions)
	listed   func(*backend.ScheduleRow)              // of ListSchedules and FireDue
	changes  func([]journal.Change) []journal.Change // of every write that answers them
	answered func(method string, cs []journal.Change)

	nodes  func([]backend.NodeInfo) []backend.NodeInfo
	lacked func(*backend.LackedPage)
	lacks  func(*backend.LackedQuery) // before the call

	// upTo changes the count that Done, Holders and Waiters are given.
	upTo func(method string, n int) int

	// nothing names methods that write nothing and answer zero values;
	// forgives names those that turn an error into success.
	nothing, forgives string

	// begun comes after a Begin of the inline store that gave the run out.
	begun func(ctx context.Context, req journal.BeginRequest, l journal.Lease)
	// deafToUndo: the inline store answers a BeginRequest.Undone and marks nothing.
	deafToUndo bool

	// store is the whole store, with its one mistake, for a fault that one method cannot make.
	store backend.Backend

	claims backend.Capability // an ability the backend says it has

	// instead of the call
	create      func(ctx context.Context, runs []backend.NewRun) ([]backend.Created, error)
	claim       func(ctx context.Context, req backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error)
	settle      func(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error)
	put         func(ctx context.Context, id workflow.RunID, l journal.Lease, recs []journal.Record) error
	reset       func(ctx context.Context, id workflow.RunID, l journal.Lease, req journal.ResetRequest) ([]journal.Change, error)
	deliver     func(ctx context.Context, id workflow.RunID, sig journal.Record) ([]journal.Change, error)
	acquire     func(ctx context.Context, id workflow.RunID) (journal.Lease, error)
	renew       func(ctx context.Context, id workflow.RunID, l journal.Lease, d time.Duration) (bool, error)
	resume      func(ctx context.Context, id workflow.RunID) ([]journal.Change, error)
	cancel      func(ctx context.Context, id workflow.RunID) ([]journal.Change, error)
	admit       func(ctx context.Context, a backend.Admission) (bool, []journal.Change, error)
	holding     func(ctx context.Context, key string) (int, backend.Limit, error)
	move        func(ctx context.Context, id workflow.RunID, version int) error
	moveAll     func(ctx context.Context, f backend.MoveFilter, version, n int) (int, error)
	live        func(ctx context.Context, flow string, pin, n int) ([]workflow.RunID, error)
	done        func([]workflow.RunID)
	cancels     func(ctx context.Context, q backend.RunQuery) (int, []journal.Change, error)
	pause       func(ctx context.Context, t backend.PauseTarget, paused bool) error
	leave       func(ctx context.Context, node string) error
	beat        func(ctx context.Context, n backend.NodeInfo) error
	prune       func(ctx context.Context, req backend.PruneRequest) (int, error)
	putSchedule func(ctx context.Context, row backend.ScheduleRow, byOperator bool) error
	asSeen      func(ctx context.Context, seen backend.ScheduleRow) (bool, error)
	fire        func(ctx context.Context, n int) ([]backend.ScheduleRow, error)
	advance     func(ctx context.Context, seen backend.ScheduleRow, next, tick time.Time, run workflow.RunID) (bool, error)
}

// faulty is a memory backend with one fault.
type faulty struct {
	*memory.Backend
	on on
	mu sync.Mutex // one claim, settle or admit of on at a time: they keep notes, and engines call them from many passes
}

// faultyInline is the store for RunInline of a faulty.
type faultyInline struct {
	journal.InlineStore
	on on
}

func (s faultyInline) Begin(ctx context.Context, req journal.BeginRequest) (journal.Begun, error) {
	if s.on.deafToUndo && req.Undone != nil {
		return journal.Begun{}, nil
	}
	b, err := s.InlineStore.Begin(ctx, req)
	if err == nil && b.Lease != (journal.Lease{}) && s.on.begun != nil {
		s.on.begun(ctx, req, b.Lease)
	}
	return b, err
}

// Has is the memory backend's, and yes to what the fault claims.
func (w *faulty) Has(c backend.Capability) bool {
	return w.Backend.Has(c) || w.on.claims != "" && c == w.on.claims
}

// edit applies a change to every value.
func edit[T any](change func(*T), vs ...*T) {
	if change == nil {
		return
	}
	for _, v := range vs {
		change(v)
	}
}

// end is the error a method returns under the fault.
func (w *faulty) end(method string, err error) error {
	if method == w.on.forgives {
		return nil
	}
	return err
}

// told is what a write answers under the fault.
func (w *faulty) told(method string, cs []journal.Change, err error) ([]journal.Change, error) {
	if w.on.changes != nil {
		cs = w.on.changes(cs)
	}
	if w.on.answered != nil {
		w.on.answered(method, cs)
	}
	return cs, w.end(method, err)
}

func (w *faulty) Create(ctx context.Context, runs ...backend.NewRun) ([]backend.Created, error) {
	runs = append([]backend.NewRun(nil), runs...)
	for i := range runs {
		if p := runs[i].Parent; p != nil { // a fault may change it
			own := *p
			runs[i].Parent = &own
		}
		edit(w.on.newRun, &runs[i])
	}
	make := w.on.create
	if make == nil {
		make = func(ctx context.Context, runs []backend.NewRun) ([]backend.Created, error) {
			return w.Backend.Create(ctx, runs...)
		}
	}
	cs, err := make(ctx, runs)
	for i := range cs {
		edit(w.on.created, &cs[i])
		cs[i].Changes, _ = w.told("Create", cs[i].Changes, nil)
	}
	return cs, err
}

func (w *faulty) Claim(ctx context.Context, req backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
	if w.on.request != nil {
		flows := map[string]backend.ServedFlow{}
		for name, f := range req.Flows {
			flows[name] = backend.ServedFlow{Since: f.Since, Versions: append([]backend.ServedVersion(nil), f.Versions...)}
		}
		req.Flows = flows
	}
	edit(w.on.request, &req)
	claim := w.on.claim
	if claim != nil {
		w.mu.Lock()
		defer w.mu.Unlock()
	}
	if claim == nil {
		claim = w.Backend.Claim
	}
	cs, ended, err := claim(ctx, req)
	for i := range cs {
		edit(w.on.claimed, &cs[i])
		edit(w.on.row, &cs[i].Row)
	}
	ended, err = w.told("Claim", ended, err)
	return cs, ended, err
}

func (w *faulty) Settle(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error) {
	edit(w.on.settled, &s)
	if w.on.settle != nil {
		w.mu.Lock()
		defer w.mu.Unlock()
		return w.on.settle(ctx, l, s)
	}
	cs, err := w.Backend.Settle(ctx, l, s)
	return w.told("Settle", cs, err)
}

func (w *faulty) Put(ctx context.Context, id workflow.RunID, l journal.Lease, recs ...journal.Record) error {
	if w.on.put != nil {
		return w.on.put(ctx, id, l, recs)
	}
	return w.end("Put", w.Backend.Put(ctx, id, l, recs...))
}

func (w *faulty) Reset(ctx context.Context, id workflow.RunID, l journal.Lease, req journal.ResetRequest) ([]journal.Change, error) {
	edit(w.on.resetting, &req)
	if w.on.reset != nil {
		return w.on.reset(ctx, id, l, req)
	}
	cs, err := w.Backend.Reset(ctx, id, l, req)
	return w.told("Reset", cs, err)
}

func (w *faulty) Deliver(ctx context.Context, id workflow.RunID, sig journal.Record) ([]journal.Change, error) {
	edit(w.on.signal, &sig)
	if w.on.deliver != nil {
		return w.on.deliver(ctx, id, sig)
	}
	cs, err := w.Backend.Deliver(ctx, id, sig)
	return w.told("Deliver", cs, err)
}

func (w *faulty) Snapshot(ctx context.Context, id workflow.RunID) (journal.Snapshot, error) {
	s, err := w.Backend.Snapshot(ctx, id)
	edit(w.on.snapshot, &s)
	return s, err
}

func (w *faulty) Input(ctx context.Context, id workflow.RunID, key string) ([]byte, error) {
	if w.on.nothing == "Input" {
		return nil, nil
	}
	return w.Backend.Input(ctx, id, key)
}

func (w *faulty) Versions(ctx context.Context) ([]backend.VersionCount, error) {
	vs, err := w.Backend.Versions(ctx)
	for i := range vs {
		edit(w.on.count, &vs[i])
	}
	return vs, err
}

func (w *faulty) Renew(ctx context.Context, id workflow.RunID, l journal.Lease, d time.Duration) (bool, error) {
	if w.on.renew != nil {
		return w.on.renew(ctx, id, l, d)
	}
	return w.Backend.Renew(ctx, id, l, d)
}

func (w *faulty) AcquireForOperator(ctx context.Context, id workflow.RunID) (journal.Lease, error) {
	if w.on.acquire != nil {
		return w.on.acquire(ctx, id)
	}
	l, err := w.Backend.AcquireForOperator(ctx, id)
	return l, w.end("AcquireForOperator", err)
}

func (w *faulty) Get(ctx context.Context, ref workflow.RunRef) (backend.RunRow, error) {
	r, err := w.Backend.Get(ctx, ref)
	edit(w.on.row, &r)
	return r, err
}

func (w *faulty) Resume(ctx context.Context, id workflow.RunID) ([]journal.Change, error) {
	if w.on.resume != nil {
		return w.on.resume(ctx, id)
	}
	cs, err := w.Backend.Resume(ctx, id)
	return w.told("Resume", cs, err)
}

func (w *faulty) Cancel(ctx context.Context, id workflow.RunID) ([]journal.Change, error) {
	if w.on.cancel != nil {
		return w.on.cancel(ctx, id)
	}
	cs, err := w.Backend.Cancel(ctx, id)
	return w.told("Cancel", cs, err)
}

// grab claims the run id, which is due, as a worker would, and gives every
// other run it took back.
func grab(ctx context.Context, b *memory.Backend, id workflow.RunID) (backend.Claimed, bool) {
	row, err := b.Get(ctx, workflow.RunRef{ID: id})
	if err != nil {
		return backend.Claimed{}, false
	}
	cs, _, _ := b.Claim(ctx, backend.ClaimRequest{Node: "n1", Max: 1000, Lease: time.Minute,
		Flows: map[string]backend.ServedFlow{row.Flow: {Versions: []backend.ServedVersion{{Version: row.Pin}}}}})
	var got backend.Claimed
	for _, c := range cs {
		if c.Row.ID == id {
			got = c
		} else {
			_, _ = b.Settle(ctx, c.Lease, journal.Settlement{Run: c.Row.ID, Abandon: true})
		}
	}
	return got, got.Row.ID != ""
}

// status is a run's status, "" when it has none.
func status(ctx context.Context, b *memory.Backend, id workflow.RunID) workflow.RunStatus {
	r, _ := b.Get(ctx, workflow.RunRef{ID: id})
	return r.Status
}

// errOf drops the status changes a write answered.
func errOf(_ []journal.Change, err error) error { return err }

func leaseLost(err error) bool { return errors.Is(err, journal.ErrLeaseLost) }

// changes is a fault that alters what every write answers.
func changes(change func(cs []journal.Change) []journal.Change) func(*memory.Backend) on {
	return always(on{changes: change})
}

// served is a fault that changes each body a claim declares.
func served(change func(*backend.ServedVersion)) func(*memory.Backend) on {
	return always(on{request: func(r *backend.ClaimRequest) {
		for _, f := range r.Flows {
			for i := range f.Versions {
				change(&f.Versions[i])
			}
		}
	}})
}

// pauses is a fault that writes only the pauses keep lets through.
func pauses(keep func(backend.PauseTarget) bool) func(*memory.Backend) on {
	return func(b *memory.Backend) on {
		return on{pause: func(ctx context.Context, t backend.PauseTarget, paused bool) error {
			if !keep(t) {
				return nil
			}
			return b.SetPaused(ctx, t, paused)
		}}
	}
}

// upTo is the count a method gets under the fault.
func (w *faulty) upTo(method string, n int) int {
	if w.on.upTo != nil {
		return w.on.upTo(method, n)
	}
	return n
}

// always is a fault that keeps no state.
func always(o on) func(*memory.Backend) on { return func(*memory.Backend) on { return o } }

// newRun is a fault that changes what Create is given.
func newRun(change func(*backend.NewRun)) func(*memory.Backend) on { return always(on{newRun: change}) }

// row is a fault that changes every row read.
func row(change func(*backend.RunRow)) func(*memory.Backend) on { return always(on{row: change}) }

// counter numbers the runs of faults that order them.
var counter atomic.Int64

// admission is a fault that changes what Admit is given.
func admission(change func(*backend.Admission)) func(*memory.Backend) on {
	return always(on{admission: change})
}

// parks is a fault that says of every key whether a parked run lets it go.
func parks(release bool) func(*memory.Backend) on {
	return admission(func(a *backend.Admission) {
		a.Keys = slices.Clone(a.Keys)
		for i := range a.Keys {
			a.Keys[i].ReleaseWhileWaiting = release
		}
	})
}

// query is a fault that changes what Query is given.
func query(change func(*backend.RunQuery)) func(*memory.Backend) on { return always(on{query: change}) }

// snapshot is a fault that changes what Snapshot answers.
func snapshot(change func(*journal.Snapshot)) func(*memory.Backend) on {
	return always(on{snapshot: change})
}

// ended changes the text of the ends a parent reads.
func ended(old, text string) func(*memory.Backend) on {
	return always(on{snapshot: func(s *journal.Snapshot) {
		for i, r := range s.Records {
			if r.Kind == journal.KindSignal {
				s.Records[i].Output = bytes.Replace(r.Output, []byte(old), []byte(text), 1)
			}
		}
	}})
}

// settled is a fault that changes what Settle is given.
func settled(change func(*journal.Settlement)) func(*memory.Backend) on {
	return always(on{settled: change})
}
