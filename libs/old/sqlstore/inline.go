package sqlstore

import (
	"context"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// The store as workflow.RunInline uses it: a run worked in this process, without
// an engine. The rules are journal.Store's (Store.rules); what stands here adds
// the time of the write's own transaction, where the rules would take the host's.
// The Backend has methods of the same names, which also keep its leases, limits
// and lock order; they call the rules, not these, but for Put and Deliver.

var _ journal.Journal = (*Store)(nil)

// Snapshot is journal.Store's Snapshot. Like Input and View it waits for no writer.
func (s *Store) Snapshot(ctx context.Context, run workflow.RunID) (journal.Snapshot, error) {
	return s.rules.Snapshot(reading(ctx), run)
}

// Input is journal.Store's Input.
func (s *Store) Input(ctx context.Context, run workflow.RunID, key string) ([]byte, error) {
	return s.rules.Input(reading(ctx), run, key)
}

// View is journal.Store's View.
func (s *Store) View(ctx context.Context, run workflow.RunID) (journal.View, error) {
	return s.rules.View(reading(ctx), run)
}

// Forget is journal.Store's Forget: this process holds no run any more.
func (s *Store) Forget() { s.rules.Forget() }

// Put is journal.Store's Put. When a refund was first made, and when it was over, is
// compared with when other runs acted and ended, so it is the time of this transaction,
// as those are.
func (s *Store) Put(ctx context.Context, run workflow.RunID, lease journal.Lease, recs ...journal.Record) error {
	return s.inTx(ctx, func(x *sqlTx) error {
		st, err := x.Run(run)
		if err != nil {
			return err
		}
		before := map[string]journal.Record{} // the refunds as they were; empty: new
		for _, r := range recs {
			if st != nil && r.Compensates != "" {
				before[r.Key] = journal.Record{}
				if old := st.Calls[r.Key]; old != nil {
					before[r.Key] = old.Record
				}
			}
		}
		if err := s.rules.Put(x.ctx, run, lease, recs...); err != nil || len(before) == 0 {
			return err
		}
		now, err := x.now()
		if err != nil {
			return err
		}
		for key, was := range before {
			is := &st.Calls[key].Record
			if was.Kept.IsZero() && !is.Kept.IsZero() { // new, or put back before its action ran (journal.Store.stamp)
				is.Started = now
			}
			if !is.Ended.IsZero() && !is.Ended.Equal(was.Ended) {
				is.Ended = now
			}
		}
		return nil
	})
}

// Settle is journal.Store's Settle, at the time of this transaction when set has none.
func (s *Store) Settle(ctx context.Context, lease journal.Lease, set journal.Settlement) (cs []journal.Change, err error) {
	err = s.inTx(ctx, func(x *sqlTx) error {
		set := set // a try that starts over reads the time anew
		now, err := x.now()
		if err != nil {
			return err
		}
		if set.Now.IsZero() {
			set.Now = now
		}
		cs, err = s.rules.Settle(x.ctx, lease, set)
		return err
	})
	return committed(cs, err)
}

// inlineKey carries the run of a Begin of the Store to the write that takes it.
type inlineKey struct{}

// Begin is journal.Store's Begin. The run has no lease of an earlier worker or operator any
// more: a pass in this process has none that ends, and an operator has one of his own.
func (s *Store) Begin(ctx context.Context, req journal.BeginRequest) (journal.Begun, error) {
	return s.rules.Begin(context.WithValue(ctx, inlineKey{}, req.Run), req)
}

// leaseInline gives the run the lease of a Begin of the Store, when this write gave it out.
func (x *sqlTx) leaseInline(run journal.RunID) error {
	st, m := x.runs[run], x.rows[run]
	if st == nil || st.Token == m.token {
		return nil
	}
	switch {
	case st.Operator:
		now, err := x.now()
		if err != nil {
			return err
		}
		m.leaseUntil = nanos(now.Add(journal.OperatorLease))
	case st.Status == journal.RunRunning:
		m.leaseUntil, m.holder = 0, ""
	}
	return nil
}

// Reset is journal.Store's Reset.
func (s *Store) Reset(ctx context.Context, run workflow.RunID, lease journal.Lease, req journal.ResetRequest) ([]journal.Change, error) {
	return s.rules.Reset(ctx, run, lease, req)
}

// Deliver is journal.Store's Deliver with the signal's arrival time read
// in the delivery's own transaction, when it has none.
func (s *Store) Deliver(ctx context.Context, run workflow.RunID, sig journal.Record) (cs []journal.Change, err error) {
	err = s.inTx(ctx, func(x *sqlTx) error {
		sig := sig                            // a try that starts over reads the time anew
		if _, err := x.Run(run); err != nil { // locked first: the wait for it is not the arrival
			return err
		}
		if sig.At.IsZero() {
			if sig.At, err = x.now(); err != nil {
				return err
			}
		}
		cs, err = s.rules.Deliver(x.ctx, run, sig)
		return err
	})
	return committed(cs, err)
}
