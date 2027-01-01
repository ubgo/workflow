package sqlstore

import (
	"context"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// Settle implements backend.Backend.
func (b *Backend) Settle(ctx context.Context, lease journal.Lease, s journal.Settlement) (cs []journal.Change, err error) {
	err = b.s.inTx(ctx, func(x *sqlTx) error {
		x.peekDown()
		cs, err = b.settle(x, lease, s)
		return err
	})
	return committed(cs, err)
}

// settle is Settle inside a transaction: the journal's rule, then the slots a
// parked run lets go. A run that stopped gives back every slot when the
// transaction saves.
//
// A settle that ends the run also cancels its children, so it must lock the live
// runs below it first (lockorder.go). Most runs have no child, and nobody can
// start one without the run's lock. So the first try locks the run alone and
// looks: with children it stops before it writes, and runs again with them
// locked first. The app's own transaction cannot run again: there the children
// are locked first whenever the settlement ends the run.
func (b *Backend) settle(x *sqlTx, lease journal.Lease, s journal.Settlement) ([]journal.Change, error) {
	if x.oneTry && goesDown(s, false) {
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
	// In the app's transaction a cancel asked since the settlement was built
	// locks the children after the run. Postgres ends the rare deadlock of that.
	if !x.oneTry && x.s.pg() && goesDown(s, st.CancelAsked) && len(st.Children) > 0 && !x.locks.hasTree(s.Run) {
		return nil, &relockError{ids: []journal.RunID{s.Run}}
	}
	if err := b.operatorLeaseEnded(x, st); err != nil {
		return nil, err
	}
	// A run that was asked to cancel wakes the runs that wait for its end, mostly its
	// parent, before the journal counts that end in the parent's group.
	if err := x.lockAbove(st); err != nil {
		return nil, err
	}
	// The settle carries the time of its commit: the end, changed and due times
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
	cs, err := b.s.rules.Settle(x.ctx, lease, s)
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
		return cs, x.releaseWaiting(s.Run)
	}
	return cs, nil
}

// Resume implements backend.Backend.
func (b *Backend) Resume(ctx context.Context, id workflow.RunID) (cs []journal.Change, err error) {
	err = b.s.inTx(ctx, func(x *sqlTx) error {
		x.peekDown()
		if err := x.lockPausesOf(id); err != nil {
			return err
		}
		st, err := x.lockDown(id) // the lock order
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
		if cs, err = b.s.rules.Resume(x.ctx, id, now); err != nil {
			return err
		}
		return x.releaseAll(id)
	})
	return committed(cs, err)
}

// Cancel implements backend.Backend.
func (b *Backend) Cancel(ctx context.Context, id workflow.RunID) (cs []journal.Change, err error) {
	err = b.s.inTx(ctx, func(x *sqlTx) error {
		x.peekDown()
		st, err := x.lockDown(id) // the lock order
		if err != nil {
			return err
		}
		if st != nil {
			if err := x.lockAbove(st); err != nil {
				return err
			}
		}
		now, err := x.now() // after the locks: the wait for them is not in it
		if err != nil {
			return err
		}
		cs, err = b.s.rules.Cancel(x.ctx, id, now, x.leaseOver(id, now))
		return err
	})
	return committed(cs, err)
}
