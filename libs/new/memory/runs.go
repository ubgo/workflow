package memory

import (
	"context"
	"fmt"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// Get implements backend.Backend: a run's row by id, or by flow and key: the
// run that holds the key, else the newest that had it. A pruned run whose key
// is kept reads as a row with its id, flow, key, input fingerprint and final
// status alone; any other that is gone is ErrNotFound.
func (b *Backend) Get(_ context.Context, ref workflow.RunRef) (backend.RunRow, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	id := ref.ID
	if id == "" {
		var ok bool
		if id, ok = b.holder(ref.Flow, ref.Key); !ok { // free
			id, ok = b.newest(ref.Flow, ref.Key)
		}
		if !ok {
			return backend.RunRow{}, fmt.Errorf("%w: run %s", journal.ErrNotFound, ref)
		}
	}
	if st := b.runs[id]; st != nil && (ref.Flow == "" || st.Flow == ref.Flow) {
		return b.row(st), nil
	}
	if p, ok := b.pruned[id]; ok && (ref.Flow == "" || p.flow == ref.Flow) {
		return backend.RunRow{ID: id, Flow: p.flow, Key: p.key, InputFP: p.inputFP, Status: p.status}, nil
	}
	return backend.RunRow{}, fmt.Errorf("%w: run %s", journal.ErrNotFound, ref)
}

// newest is the newest run that had a key which is free. That need not be the last one the
// key named: a reset gives the key back to an older run for a while.
func (b *Backend) newest(flow, key string) (id workflow.RunID, ok bool) {
	id, ok = b.keys[keyOf(flow, key)] // also of one that is pruned
	for _, st := range b.runs {
		if st.Flow == flow && st.Key == key && (b.meta[id] == nil || b.meta[st.Run].seq > b.meta[id].seq) {
			id, ok = st.Run, true
		}
	}
	return id, ok
}

// Resume implements backend.Backend: it makes a failed or changed run due
// again as it stands. A run that has ended is ErrRunEnded; one in any other
// status, and a plain job, is ErrMisuse.
func (b *Backend) Resume(ctx context.Context, id workflow.RunID) ([]journal.Change, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	cs, err := b.store.Resume(ctx, id, b.clock.Now())
	return clone(cs), err
}

// Cancel implements backend.Backend: it ends a run that no worker has, and
// asks a running one to stop, which ends when its pass does, or at a claim
// once its lease is over. A run that has ended is ErrRunEnded.
func (b *Backend) Cancel(ctx context.Context, id workflow.RunID) ([]journal.Change, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	cs, err := b.store.Cancel(ctx, id, b.clock.Now(), b.leaseOver(id))
	return clone(cs), err
}

// Settle implements backend.Backend: it ends a pass, writes what became of the
// run and gives back the limit slots the run no longer needs. A lease that is
// not the run's current one is ErrLeaseLost and changes nothing.
func (b *Backend) Settle(ctx context.Context, lease journal.Lease, s journal.Settlement) ([]journal.Change, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.fence(s.Run, lease); err != nil {
		return nil, err
	}
	st := b.runs[s.Run]
	s = clone(s)
	// The backend stamps the settle's times at the write: the engine's
	// reading in Settlement.Now never decides the end time.
	s.Now = b.clock.Now()
	if s.Continue != nil { // the next generation's target, judged on the flow row as it is now
		c := *s.Continue
		c.Target, c.ContinueFrom = b.continueTarget(st)
		s.Continue = &c
	}
	cs, err := b.store.Settle(ctx, lease, s)
	if err != nil {
		return nil, err
	}
	b.meta[s.Run].leaseEnd = time.Time{}
	if !s.Abandon && s.Continue == nil && !st.Status.Stopped() { // a stopped run's slots are gone (update)
		b.release(s.Run, true)
	}
	return clone(cs), nil
}

// continueTarget is the version the flow row gives a new run with the run's
// id, and the ContinueFrom every live node serving it declares on its body of
// that version (0 when one declares none, or no live node serves it).
func (b *Backend) continueTarget(st *journal.RunState) (target, from int) {
	row := b.flows[st.Flow]
	if row == nil {
		return 0, 0
	}
	target = row.versionFor(st.Run)
	return target, backend.ContinueFrom(row.serving(b.clock.Now()), target)
}

// Move implements backend.Mover: it pins a run to another version, whose body
// runs its next pass. It does not look whether a worker serves that version:
// without one the run waits (Versions says so). A run that has ended is
// ErrRunEnded.
func (b *Backend) Move(_ context.Context, id workflow.RunID, version int) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.move(id, version)
}

// move is Move, for a caller that holds the lock.
func (b *Backend) move(id workflow.RunID, version int) error {
	st := b.runs[id]
	switch {
	case st == nil:
		return fmt.Errorf("%w: run %s", journal.ErrNotFound, id)
	case st.Status.Ended():
		return fmt.Errorf("%w: run %s", journal.ErrRunEnded, id)
	}
	st.Pin = version
	b.meta[id].namedGen = 0
	b.meta[id].offered = "" // a waiter of the version it leaves has the slot now
	b.meta[id].unblock()    // the body of the new version may name other keys, or none
	return nil
}

// MoveMatching implements backend.BulkMover: it moves up to n runs of the
// filter that have not ended, by run id, and answers how many. An n of 0 or
// below moves none.
func (b *Backend) MoveMatching(_ context.Context, f backend.MoveFilter, version, n int) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	n = backend.UpTo(n)
	moved := 0
	for _, id := range b.sortedIDs() {
		st := b.runs[id]
		if moved == n || !f.Fits(st) {
			continue
		}
		if err := b.move(id, version); err != nil {
			return moved, err
		}
		moved++
	}
	return moved, nil
}
