package journal

import (
	"context"
	"fmt"
	"time"
)

// Create makes a run without taking it, for an engine's backend: a new run
// queued as Begin would create it, or what the start of a child comes to
// (childstart.go): Begun.Stopping, Begun.Unstarted, or the child, new, started
// again or as it was. The Begun has no lease. existed says the run was there.
func (s *Store) Create(ctx context.Context, req BeginRequest) (b Begun, existed bool, err error) {
	changes, err := s.change(ctx, func(tx Tx) error {
		st, err := tx.Run(req.Run)
		if err != nil {
			return err
		}
		existed = st != nil
		if existed {
			if err := st.same(req); err != nil {
				return err
			}
		}
		if req.Parent != nil {
			c, err := startChild(tx, st, req)
			if err == nil {
				b = c.b
			}
			return err
		}
		if !existed {
			if st, err = create(tx, req); err != nil {
				return err
			}
		}
		b = st.begun()
		return nil
	})
	b.Changes = changes
	return b, existed, err
}

// Cancel is Backend.Cancel's rule: a run no pass holds ends cancelled at
// once, a running one gets a cancel request, and an ended one is refused.
// leaseOver says that a running run's lease has run out: it ends at once too.
func (s *Store) Cancel(ctx context.Context, run RunID, now time.Time, leaseOver bool) ([]Change, error) {
	return s.change(ctx, func(tx Tx) error {
		st, err := find(tx, run)
		if err != nil {
			return err
		}
		if st.Status.Ended() {
			return fmt.Errorf("%w: run %s is %s", ErrRunEnded, run, st.Status)
		}
		return cancelRun(tx, st, now, leaseOver)
	})
}

// Resume is Backend.Resume's rule: a failed or changed run is due again as
// it stands. A failed plain job, or a run in any other status, is ErrMisuse.
func (s *Store) Resume(ctx context.Context, run RunID, now time.Time) ([]Change, error) {
	return s.change(ctx, func(tx Tx) error {
		st, err := find(tx, run)
		if err != nil {
			return err
		}
		switch {
		case st.Status.Ended():
			return fmt.Errorf("%w: run %s is %s", ErrRunEnded, run, st.Status)
		case st.Status != RunFailed && st.Status != RunChanged:
			return fmt.Errorf("%w: run %s is %s: only a failed or changed run is resumed", ErrMisuse, run, st.Status)
		case st.Status == RunFailed && st.plainJob():
			return fmt.Errorf("%w: run %s is a plain job, which has no saved call to continue over: reset it from %q", ErrMisuse, run, FromBody)
		}
		return resume(tx, st, now)
	})
}
