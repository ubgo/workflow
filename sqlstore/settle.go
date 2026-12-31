package sqlstore

import (
	"context"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// Settle implements backend.Backend.
func (b *Backend) Settle(ctx context.Context, lease journal.Lease, s journal.Settlement) (cs []journal.Change, err error) {
	relock := false // set when a first try found the subtree must be locked first
	err = b.s.inTx(ctx, func(ctx context.Context, x *sqlTx) error {
		x.peekDown()
		cs, err = b.settle(ctx, x, lease, s, &relock)
		return err
	})
	return committed(cs, err)
}

// settle is Settle inside a transaction: the journal's rule, then the
// slots a parked run lets go (a run that stopped gives back every slot
// when the transaction saves).
//
// A settle that goes down the tree locks the run's live subtree first (the
// lock order, design 6.5). Most runs have no child, and nobody can start one
// without the run's lock, so the first try locks the run and looks: with none it
// goes on, else it stops before it writes, and the next try locks in order.
// relock is nil in the app's own transaction, which cannot be run again: it
// locks the subtree first when the settlement says it goes down, and for a
// cancel asked since, the journal locks the children after the run; Postgres
// breaks the rare cycle that makes.
func (b *Backend) settle(ctx context.Context, x *sqlTx, lease journal.Lease, s journal.Settlement, relock *bool) ([]journal.Change, error) {
	if relock == nil && goesDown(s, false) || relock != nil && *relock {
		if _, err := x.lockTree(s.Run); err != nil {
			return nil, err
		}
	}
	st, err := x.Run(s.Run)
	if err != nil {
		return nil, err
	}
	if st == nil {
		return nil, notFound(s.Run)
	}
	if relock != nil && !*relock && goesDown(s, st.CancelAsked) && len(st.Children) > 0 && x.s.pg() {
		*relock = true
		return nil, errRelock
	}
	if err := b.operatorLeaseEnded(x, st); err != nil {
		return nil, err
	}
	// The settle carries its commit time (6.2): the end, changed and due times
	// are the database's now in this transaction; Settlement.Now, the engine's
	// reading when it built the settlement, never decides them.
	if s.Now, err = x.now(); err != nil {
		return nil, err
	}
	if s.Continue != nil { // the next generation's target, judged on the flow row as it is now
		c := *s.Continue
		if c.Target, c.ContinueFrom, err = x.continueTarget(st); err != nil {
			return nil, err
		}
		s.Continue = &c
	}
	cs, err := b.s.rules.Settle(ctx, lease, s)
	if err != nil {
		return nil, err
	}
	if st, err = x.Run(s.Run); err != nil { // the state the settle wrote
		return nil, err
	}
	x.rows[s.Run].leaseUntil = 0
	switch {
	case s.Abandon, s.Continue != nil:
	case st.Status == journal.RunWaiting || st.Status == journal.RunQueued:
		return cs, x.releaseSlots(s.Run, true)
	}
	return cs, nil
}

// Resume implements backend.Backend.
func (b *Backend) Resume(ctx context.Context, id workflow.RunID) (cs []journal.Change, err error) {
	err = b.s.inTx(ctx, func(ctx context.Context, x *sqlTx) error {
		x.peekDown()
		st, err := x.lockDown(id) // the lock order (design 6.5)
		if err != nil {
			return err
		}
		if st != nil {
			x.upTo(st.Parent)
		}
		if err := x.lockParentGroup(st); err != nil {
			return err
		}
		now, err := x.now() // after the locks: the wait for them is not in it
		if err != nil {
			return err
		}
		if cs, err = b.s.rules.Resume(ctx, id, now); err != nil {
			return err
		}
		return x.releaseSlots(id, false)
	})
	return committed(cs, err)
}

// Cancel implements backend.Backend.
func (b *Backend) Cancel(ctx context.Context, id workflow.RunID) (cs []journal.Change, err error) {
	err = b.s.inTx(ctx, func(ctx context.Context, x *sqlTx) error {
		if _, err := x.lockDown(id); err != nil { // the lock order (design 6.5)
			return err
		}
		now, err := x.now() // after the locks: the wait for them is not in it
		if err != nil {
			return err
		}
		cs, err = b.s.rules.Cancel(ctx, id, now, x.leaseOver(id, now))
		return err
	})
	return committed(cs, err)
}
