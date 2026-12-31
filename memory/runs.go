package memory

import (
	"context"
	"fmt"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// Get implements backend.Backend.
func (b *Backend) Get(_ context.Context, ref workflow.RunRef) (backend.RunRow, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	id := ref.ID
	if id == "" {
		var ok bool
		if id, ok = b.holder(ref.Flow, ref.Key); !ok { // free: the last run it named
			id, ok = b.keys[keyOf(ref.Flow, ref.Key)]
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

// Resume implements backend.Backend.
func (b *Backend) Resume(ctx context.Context, id workflow.RunID) (cs []journal.Change, err error) {
	err = b.locked(func() error { cs, err = b.store.Resume(ctx, id, b.clock.Now()); return err })
	return clone(cs), err
}

// Cancel implements backend.Backend.
func (b *Backend) Cancel(ctx context.Context, id workflow.RunID) (cs []journal.Change, err error) {
	err = b.locked(func() error { cs, err = b.store.Cancel(ctx, id, b.clock.Now(), b.leaseOver(id)); return err })
	return clone(cs), err
}

// Settle implements backend.Backend.
func (b *Backend) Settle(ctx context.Context, lease journal.Lease, s journal.Settlement) ([]journal.Change, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.fence(s.Run, lease); err != nil {
		return nil, err
	}
	st := b.runs[s.Run]
	s = clone(s)
	// The backend stamps the settle's times at the write (6.2): the engine's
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

// Move implements backend.Mover.
func (b *Backend) Move(_ context.Context, id workflow.RunID, version int) error {
	return b.locked(func() error { return b.move(id, version) })
}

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
	b.meta[id].unblock() // the body of the new version may name other keys, or none
	return nil
}

// MoveMatching implements backend.BulkMover.
func (b *Backend) MoveMatching(_ context.Context, f backend.MoveFilter, version, n int) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	moved := 0
	for _, id := range b.sortedIDs() {
		st := b.runs[id]
		if moved == n || st.Flow != f.Flow || st.Pin != f.Pin || st.Status.Ended() || f.NoRecords && len(st.Calls) > 0 {
			continue
		}
		if err := b.move(id, version); err != nil {
			return moved, err
		}
		moved++
	}
	return moved, nil
}
