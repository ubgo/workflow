package sqlrecorder

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/recorder"
)

// drop deletes a batch of runs, handing them to the archive first, and
// returns how many it deleted.
func (s *Store) drop(ctx context.Context, ids []workflow.RunID, now time.Time, ret recorder.Retention, res *recorder.PruneResult) (int, error) {
	handed := map[workflow.RunID]recorder.Run{}
	if ret.Archive != nil {
		runs, err := s.load(ctx, ids)
		if err != nil {
			return 0, err
		}
		for _, r := range runs {
			handed[r.ID] = r.Clone() // Archive may change what it is handed
		}
		if err := ret.Archive(ctx, runs); err != nil {
			return 0, fmt.Errorf("sqlrecorder: archive: %w", err)
		}
		res.Archived += len(runs)
	}
	// once the archive took the batch, it is deleted even if ctx ended, so it
	// is not handed over again
	ctx = context.WithoutCancel(ctx)
	n := 0
	err := s.tx(ctx, func(ctx context.Context, tx *sql.Tx, alive func()) error {
		n = 0
		for _, id := range ids {
			alive()
			r, err := s.lockRun(ctx, tx, id)
			if err != nil {
				return err
			}
			if r == nil {
				continue
			}
			if _, d := ret.Due(*r, now); !d {
				continue // written meanwhile: no longer due
			}
			if err := s.lockCalls(ctx, tx, []workflow.RunID{id}); err != nil {
				return err
			}
			if s.archiveTable || ret.Archive != nil {
				// the run as it stands under the lock, with its newest calls
				if r.Calls, err = s.calls(ctx, tx, id); err != nil {
					return err
				}
			}
			if ret.Archive != nil && !reflect.DeepEqual(*r, handed[id]) {
				continue // written since Archive took it: handed over again
			}
			if s.archiveTable {
				if err := s.archive(ctx, tx, *r); err != nil {
					return err
				}
			}
			for _, t := range []string{"calls", "labels"} {
				if _, err := tx.ExecContext(ctx, s.d.bind("DELETE FROM "+s.table(t)+" WHERE run_id = ?"), string(id)); err != nil {
					return err
				}
			}
			if _, err := tx.ExecContext(ctx, s.d.bind("DELETE FROM "+s.table("runs")+" WHERE id = ?"), string(id)); err != nil {
				return err
			}
			n++
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	res.Deleted += n
	return n, nil
}

// trim drops the calls of the runs of a batch still due for it, and returns
// how many it trimmed.
func (s *Store) trim(ctx context.Context, ids []workflow.RunID, now time.Time, ret recorder.Retention) (int, error) {
	n := 0
	err := s.tx(ctx, func(ctx context.Context, tx *sql.Tx, alive func()) error {
		n = 0
		for _, id := range ids {
			alive()
			r, err := s.lockRun(ctx, tx, id)
			if err != nil {
				return err
			}
			if r == nil {
				continue
			}
			if t, _ := ret.Due(*r, now); !t {
				continue
			}
			if err := s.lockCalls(ctx, tx, []workflow.RunID{id}); err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, s.d.bind("DELETE FROM "+s.table("calls")+" WHERE run_id = ?"), string(id)); err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, s.d.bind("UPDATE "+s.table("runs")+" SET trimmed = 1 WHERE id = ?"), string(id)); err != nil {
				return err
			}
			n++
		}
		return nil
	})
	return n, err
}

// load reads runs with their calls.
func (s *Store) load(ctx context.Context, ids []workflow.RunID) ([]recorder.Run, error) {
	out := make([]recorder.Run, 0, len(ids))
	for _, id := range ids {
		r, err := s.Run(ctx, id)
		if errors.Is(err, workflow.ErrNotFound) {
			continue // another prune took it
		}
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, nil
}
