package memory

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// operatorLease is how long an operator holds a run, unless the change it was
// taken for ends the lease sooner.
const operatorLease = 5 * time.Minute

// operatorHolds reports whether an operator's lease on the run is live, by the
// backend's clock: the one answer to who may claim the run, whose key it is
// and whether the operator may still write. An operator that never came back
// holds nothing once the lease has ended.
func (b *Backend) operatorHolds(st *journal.RunState) bool {
	return st.Operator && b.meta[st.Run].leaseEnd.After(b.clock.Now())
}

// leaseOver reports whether the run is running under a lease that has run
// out: its worker is dead, whether or not a claim came yet.
func (b *Backend) leaseOver(id workflow.RunID) bool {
	st := b.runs[id]
	if st == nil || st.Status != journal.RunRunning {
		return false
	}
	end := b.meta[id].leaseEnd
	return !end.IsZero() && !end.After(b.clock.Now()) // zero: a pass of RunInline, which has no lease that ends
}

// current reports whether lease is the run's current one. A pass's lease is
// until the next claim takes the run, an operator's until its time is up.
func (b *Backend) current(st *journal.RunState, lease journal.Lease) bool {
	return lease.Token != "" && strconv.FormatInt(st.Token, 10) == lease.Token && (!st.Operator || b.operatorHolds(st))
}

// inPass reports whether lease is that of the pass that runs the run now.
func (b *Backend) inPass(st *journal.RunState, lease journal.Lease) bool {
	return b.current(st, lease) && st.Status == journal.RunRunning && !st.Operator
}

// fence is the check of every write under a lease: nil when it is the run's
// current one, ErrLeaseLost when it is not.
func (b *Backend) fence(run workflow.RunID, lease journal.Lease) error {
	st := b.runs[run]
	if st == nil {
		return fmt.Errorf("%w: run %s", journal.ErrNotFound, run)
	}
	if !b.current(st, lease) {
		return journal.ErrLeaseLost
	}
	return nil
}

// Renew implements backend.Backend: it makes a pass's lease last until d from
// now, counts the node as live, and reports whether the run was asked to
// cancel. ErrLeaseLost: the pass no longer has the run and must stop.
func (b *Backend) Renew(_ context.Context, run workflow.RunID, lease journal.Lease, d time.Duration) (bool, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.fence(run, lease); err != nil {
		return false, err
	}
	st := b.runs[run]
	if !b.inPass(st, lease) {
		return false, journal.ErrLeaseLost
	}
	m := b.meta[run]
	m.leaseEnd = b.clock.Now().Add(d)
	b.seen(st.Flow, m.node)
	return st.CancelAsked, nil
}

// AcquireForOperator implements backend.Backend: it takes a lease of five
// minutes on a run that no worker has, for a Reset or another change by a
// person. A running run, or one another operator holds, is ErrLeaseLost, a
// cancelled one ErrRunEnded, and a done one whose key a later run holds
// ErrExists.
func (b *Backend) AcquireForOperator(ctx context.Context, run workflow.RunID) (journal.Lease, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	st := b.runs[run]
	switch {
	case st == nil:
		return journal.Lease{}, fmt.Errorf("%w: run %s", journal.ErrNotFound, run)
	case st.Status == journal.RunCancelled:
		return journal.Lease{}, fmt.Errorf("%w: run %s", journal.ErrRunEnded, run)
	case st.Status == journal.RunRunning:
		return journal.Lease{}, fmt.Errorf("%w: run %s is running", journal.ErrLeaseLost, run)
	case b.operatorHolds(st):
		return journal.Lease{}, fmt.Errorf("%w: an operator holds run %s", journal.ErrLeaseLost, run)
	}
	if st.Key != "" {
		if id, ok := b.holder(st.Flow, st.Key); ok && id != run { // only a done run lost its key
			return journal.Lease{}, fmt.Errorf("%w: run %s holds key %q now", journal.ErrExists, id, st.Key)
		}
	}
	bg, err := b.store.Begin(ctx, journal.BeginRequest{Run: run, Operator: true, Now: b.clock.Now()})
	if err != nil {
		return journal.Lease{}, err
	}
	b.meta[run].leaseEnd = b.clock.Now().Add(operatorLease)
	if st.Key != "" {
		b.lent[keyOf(st.Flow, st.Key)] = run // held for the reset, which takes the key for good
	}
	return bg.Lease, nil
}
