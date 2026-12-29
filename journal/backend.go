package journal

import (
	"context"
	"fmt"
	"time"
)

// Create makes a run without taking it, for an engine's backend: a new run
// queued as Begin would create it, or, for a child whose parent's call is
// made again (req.Parent names another record than the one that started
// it), the child's start again in the same write, unless the child is
// running: then Begun.Stopping says so, the parent's call parks, and the write
// that ends the child's old attempt makes the parent due to ask again. The
// Begun has no lease. existed says the run was there.
func (s *Store) Create(ctx context.Context, req BeginRequest) (b Begun, existed bool, err error) {
	b.Changes, err = s.change(ctx, func(tx Tx) error {
		st, err := tx.Run(req.Run)
		if err != nil {
			return err
		}
		if st == nil {
			if st, err = create(tx, req); err != nil {
				return err
			}
			b = st.begun()
			return nil
		}
		existed = true
		if err := st.same(req); err != nil {
			return err
		}
		moved := req.Parent != nil && (st.Parent == nil || st.Parent.Address != req.Parent.Address)
		stopping := moved && st.Status == RunRunning
		switch {
		case stopping:
			if _, err := current(tx, req.Parent); err != nil {
				return err
			}
			st.waitFor(req.Parent)
		case req.Parent != nil:
			if err := adopt(tx, st, req); err != nil {
				return err
			}
		}
		b = st.begun()
		b.Stopping = stopping
		return nil
	})
	return b, existed, err
}

// Cancel is Backend.Cancel's rule: a run no pass holds ends cancelled at
// once, a running one gets a cancel request, and an ended one is refused.
func (s *Store) Cancel(ctx context.Context, run RunID, now time.Time) ([]Change, error) {
	return s.change(ctx, func(tx Tx) error {
		st, err := find(tx, run)
		if err != nil {
			return err
		}
		if st.Status.Ended() {
			return fmt.Errorf("%w: run %s is %s", ErrRunEnded, run, st.Status)
		}
		return cancelRun(tx, st, now)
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
