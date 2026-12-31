package sqlstore

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// Backend is the Store as a backend.Backend: the journal's
// rules are journal.Store's over the run tables, written once; this file
// and its siblings add what a backend owns: the key index, leases on the
// database's clock, the claim, the flow rows with their nodes and
// versions, limits, pauses and schedules.
type Backend struct {
	s *Store

	mu   sync.Mutex
	seen map[nodeKey]seenNode // what this process last wrote of a node
}

// Backend returns the store as a backend.Backend.
func (s *Store) Backend() *Backend {
	return &Backend{s: s, seen: map[nodeKey]seenNode{}}
}

// Store is the store the backend runs on.
func (b *Backend) Store() *Store { return b.s }

// Has implements backend.Abilities: every optional ability this package has,
// and the reserved fields it keeps.
func (b *Backend) Has(c backend.Capability) bool {
	switch c {
	case backend.CapQueue, backend.CapPriority, backend.CapLabels:
		return true
	case backend.CapNotify:
		return b.s.listener != nil
	}
	return backend.Implements(b, c)
}

// Listen implements backend.Notifier with the store's Listener (WithListener)
// on its wake channel; without one it refuses, and Has(CapNotify) is false.
func (b *Backend) Listen(ctx context.Context, wake func()) error {
	if b.s.listener == nil {
		return fmt.Errorf("%w: no Listener (WithListener)", ErrInvalid)
	}
	if p, ok := b.s.listener.(PoolListener); ok && p.Pool() == b.s.db {
		b.s.listening.Add(1)
		defer b.s.listening.Add(-1)
	}
	return b.s.listener.Listen(ctx, b.s.WakeChannel(), wake)
}

// Now implements backend.Backend: the database's clock.
func (b *Backend) Now(ctx context.Context) (time.Time, error) { return b.s.Now(ctx) }

// Snapshot implements journal.Journal.
func (b *Backend) Snapshot(ctx context.Context, run workflow.RunID) (journal.Snapshot, error) {
	return b.s.rules.Snapshot(reading(ctx), run)
}

// Put implements journal.Journal.
func (b *Backend) Put(ctx context.Context, run workflow.RunID, lease journal.Lease, recs ...journal.Record) error {
	return b.s.inTx(ctx, func(ctx context.Context, x *sqlTx) error {
		st, err := x.Run(run)
		if err != nil {
			return err
		}
		if err := b.operatorLeaseEnded(x, st); err != nil {
			return err
		}
		return b.s.Put(ctx, run, lease, recs...)
	})
}

// Reset implements journal.Journal: it ends the operator lease, and the run
// wins its limit slots again at its next claim.
func (b *Backend) Reset(
	ctx context.Context, run workflow.RunID, lease journal.Lease, req journal.ResetRequest,
) (cs []journal.Change, err error) {
	err = b.s.inTx(ctx, func(ctx context.Context, x *sqlTx) error {
		x.peekDown()
		st, err := x.lockDown(run) // the lock order (design 6.5)
		if err != nil {
			return err
		}
		if st != nil {
			x.upTo(st.Parent)
		}
		if err := x.lockParentGroup(st); err != nil {
			return err
		}
		if err := b.operatorLeaseEnded(x, st); err != nil {
			return err
		}
		// The reset carries its commit time (6.5): the attempt's end and the
		// run's due time are the database's now in this transaction, never
		// the engine's reading in req.Now.
		if req.Now, err = x.now(); err != nil {
			return err
		}
		if cs, err = b.s.rules.Reset(ctx, run, lease, req); err != nil {
			return err
		}
		if err := x.releaseSlots(run, false); err != nil {
			return err
		}
		x.rows[run].leaseUntil = 0
		return nil
	})
	return committed(cs, err)
}

// committed is a write's answer: the status changes of the try that
// committed, none with an error (design 6.2.2).
func committed(cs []journal.Change, err error) ([]journal.Change, error) {
	if err != nil {
		return nil, err
	}
	return cs, nil
}

// Deliver implements journal.Journal.
func (b *Backend) Deliver(ctx context.Context, run workflow.RunID, sig journal.Record) ([]journal.Change, error) {
	return b.s.Deliver(ctx, run, sig)
}

// Input implements journal.Journal.
func (b *Backend) Input(ctx context.Context, run workflow.RunID, key string) ([]byte, error) {
	return b.s.rules.Input(reading(ctx), run, key)
}

// View implements backend.Viewer.
func (b *Backend) View(ctx context.Context, run workflow.RunID) (journal.View, error) {
	return b.s.rules.View(reading(ctx), run)
}

// notFound is the error for a run that is not there.
func notFound(ref any) error { return fmt.Errorf("%w: run %v", journal.ErrNotFound, ref) }

var (
	_ backend.Backend       = (*Backend)(nil)
	_ backend.Abilities     = (*Backend)(nil)
	_ backend.Notifier      = (*Backend)(nil)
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
	_ backend.TxBackend     = (*Backend)(nil)
	_ backend.NodeKeeper    = (*Backend)(nil)
	_ backend.FeatureLister = (*Backend)(nil)
)
