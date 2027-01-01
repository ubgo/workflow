package sqlstore

import (
	"context"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// The store as workflow.RunInline uses it: a run worked in this process, without
// an engine. The rules are journal.Store's (Store.rules); what stands here adds
// the time of the write's own transaction, where the rules would take the host's.
// The Backend has methods of the same names, which also keep its leases, limits
// and lock order; they call the rules, not these, but for Put and Deliver.

var _ journal.Journal = (*Store)(nil)

// Snapshot is journal.Store's Snapshot.
func (s *Store) Snapshot(ctx context.Context, run workflow.RunID) (journal.Snapshot, error) {
	return s.rules.Snapshot(ctx, run)
}

// Input is journal.Store's Input.
func (s *Store) Input(ctx context.Context, run workflow.RunID, key string) ([]byte, error) {
	return s.rules.Input(ctx, run, key)
}

// View is journal.Store's View.
func (s *Store) View(ctx context.Context, run workflow.RunID) (journal.View, error) {
	return s.rules.View(ctx, run)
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
			if was.Key == "" {
				is.Started = now
			}
			if !is.Ended.IsZero() && !is.Ended.Equal(was.Ended) {
				is.Ended = now
			}
		}
		return nil
	})
}

// Settle is journal.Store's Settle. When the run's last pass ended is compared
// with when refunds were made, so it is the time of this transaction, whatever
// clock the host of an inline run gives.
func (s *Store) Settle(ctx context.Context, lease journal.Lease, set journal.Settlement) (cs []journal.Change, err error) {
	err = s.inTx(ctx, func(x *sqlTx) error {
		now, err := x.now()
		if err != nil {
			return err
		}
		if set.Now.IsZero() {
			set.Now = now
		}
		if cs, err = s.rules.Settle(x.ctx, lease, set); err != nil {
			return err
		}
		x.passEnds(now)
		return nil
	})
	return committed(cs, err)
}

// passEnds gives the passes that this transaction ended its own time, now, in
// place of the host's: those whose end is not the one that was read.
func (x *sqlTx) passEnds(now time.Time) {
	for id, st := range x.runs {
		if !st.LastPass.Equal(x.rows[id].lastPass) {
			st.LastPass = now
		}
	}
}

// passesKey marks the ctx of a write that may end passes by the host's clock:
// table.Update times them (passEnds). Not in a transaction around the
// journal's: Begin keeps in this process that it holds the run, and takes that
// back only when its own write fails.
type passesKey struct{}

// endingPasses is ctx for such a write.
func endingPasses(ctx context.Context) context.Context {
	return context.WithValue(ctx, passesKey{}, true)
}

// Begin is journal.Store's Begin. It may find the run's last pass dead, whose
// end is timed as in Settle.
func (s *Store) Begin(ctx context.Context, req journal.BeginRequest) (journal.Begun, error) {
	return s.rules.Begin(endingPasses(ctx), req)
}

// Reset is journal.Store's Reset, timed as Begin.
func (s *Store) Reset(ctx context.Context, run workflow.RunID, lease journal.Lease, req journal.ResetRequest) ([]journal.Change, error) {
	return s.rules.Reset(endingPasses(ctx), run, lease, req)
}

// Deliver is journal.Store's Deliver with the signal's arrival time read
// in the delivery's own transaction, when it has none.
func (s *Store) Deliver(ctx context.Context, run workflow.RunID, sig journal.Record) (cs []journal.Change, err error) {
	err = s.inTx(ctx, func(x *sqlTx) error {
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
