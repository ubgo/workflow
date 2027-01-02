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

// Backend is a Store as a backend.Backend, which an engine works on:
// engine.New(store.Backend()). It has every optional ability of engine/backend, but
// for the notifications, which need WithListener. An app calls the engine, not this;
// its methods are for the engine and for tests.
type Backend struct {
	s *Store

	mu   sync.Mutex
	seen map[nodeKey]seenNode // what this process last wrote of a node
}

// Backend returns the store as a backend.Backend, for engine.New.
func (s *Store) Backend() *Backend {
	return &Backend{s: s, seen: map[nodeKey]seenNode{}}
}

// Store is the store the backend runs on.
func (b *Backend) Store() *Store { return b.s }

// Has implements backend.Abilities.
func (b *Backend) Has(c backend.Capability) bool {
	switch c {
	case backend.CapQueue, backend.CapPriority, backend.CapLabels:
		return true
	case backend.CapNotify:
		return b.s.listener != nil
	}
	return backend.Implements(b, c)
}

// Listen implements backend.Notifier: it calls wake for each notification until ctx
// ends. Without WithListener it is ErrInvalid, and Has(CapNotify) is false. A PoolListener
// that would take the last connection of the store's own pool is refused.
func (b *Backend) Listen(ctx context.Context, wake func()) error {
	if b.s.listener == nil {
		return fmt.Errorf("%w: no Listener (WithListener)", ErrInvalid)
	}
	if p, ok := b.s.listener.(PoolListener); ok && p.Pool() == b.s.db {
		held := int(b.s.listening.Add(1)) // for a moment with one that is being closed: the next try gets its place
		defer b.s.listening.Add(-1)
		if open := b.s.db.Stats().MaxOpenConnections; open > 0 && held >= open {
			return fmt.Errorf("sqlstore: the pool has %d connections (SetMaxOpenConns) and its listeners would hold them all, with none left for work: "+
				"raise it, or leave out WithListener; workers look for work once a poll until then", open)
		}
	}
	return b.s.listener.Listen(ctx, b.s.WakeChannel(), wake)
}

// Now implements backend.Backend: the time on the database's clock.
func (b *Backend) Now(ctx context.Context) (time.Time, error) { return b.s.Now(ctx) }

// Snapshot implements journal.Journal: ErrNotFound for a run that is not there.
func (b *Backend) Snapshot(ctx context.Context, run workflow.RunID) (journal.Snapshot, error) {
	return b.s.rules.Snapshot(reading(ctx), run)
}

// Put implements journal.Journal: ErrLeaseLost when lease no longer holds the run.
func (b *Backend) Put(ctx context.Context, run workflow.RunID, lease journal.Lease, recs ...journal.Record) error {
	return b.s.inTx(ctx, func(x *sqlTx) error {
		st, err := x.Run(run)
		if err != nil {
			return err
		}
		if err := b.operatorLeaseEnded(x, st); err != nil {
			return err
		}
		return b.s.Put(x.ctx, run, lease, recs...)
	})
}

// Reset implements journal.Journal: it ends the operator's lease, and the run asks
// for its limit slots again at its next claim.
func (b *Backend) Reset(
	ctx context.Context, run workflow.RunID, lease journal.Lease, req journal.ResetRequest,
) (cs []journal.Change, err error) {
	err = b.s.inTx(ctx, func(x *sqlTx) error {
		x.peekDown()
		if err := x.lockPausesOf(run); err != nil {
			return err
		}
		st, err := x.lockDown(run) // what is below it first (lockorder.go)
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
		// The end of the attempt and the run's due time are the database's time in
		// this transaction, not the engine's reading of it before.
		if req.Now, err = x.now(); err != nil {
			return err
		}
		if cs, err = b.s.rules.Reset(x.ctx, run, lease, req); err != nil {
			return err
		}
		if err := x.releaseAll(run); err != nil {
			return err
		}
		x.rows[run].leaseUntil = 0
		return nil
	})
	return committed(cs, err)
}

// committed is a write's answer: the status changes of the try that committed, and
// none with an error.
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
	_ backend.NeedLister    = (*Backend)(nil)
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
