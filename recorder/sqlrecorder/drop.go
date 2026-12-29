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

// drop deletes runs, handing them to the archive first, and counts them.
func (s *Store) drop(ctx context.Context, ids []workflow.RunID, now time.Time, ret recorder.Retention, res *recorder.PruneResult) error {
	handed := map[workflow.RunID]recorder.Run{}
	if ret.Archive != nil {
		runs, err := s.load(ctx, ids)
		if err != nil {
			return err
		}
		for _, r := range runs {
			handed[r.ID] = r.Clone() // Archive may change what it is handed
		}
		if err := ret.Archive(ctx, runs); err != nil {
			return fmt.Errorf("sqlrecorder: archive: %w", err)
		}
		res.Archived += len(runs)
		// once the archive took them, they are deleted even if ctx ended, so
		// they are not handed over again
		ctx = context.WithoutCancel(ctx)
	}
	for _, id := range ids {
		dropped := false
		err := s.write(ctx, "prune runs", func(ctx context.Context, tx *sql.Conn) error {
			dropped = false
			r, err := s.lockRun(ctx, tx, id)
			if err != nil || r == nil {
				return err
			}
			if _, d := ret.Due(*r, now); !d {
				return nil // written meanwhile: no longer due
			}
			if s.archiveTable || ret.Archive != nil {
				// the run as it stands under the lock, with its newest calls
				if r.Calls, err = s.calls(ctx, tx, id); err != nil {
					return err
				}
			}
			if ret.Archive != nil && !reflect.DeepEqual(*r, handed[id]) {
				return nil // written since Archive took it: handed over again
			}
			if s.archiveTable {
				if err := s.archive(ctx, tx, *r); err != nil {
					return err
				}
			}
			dropped = true
			for _, q := range []string{s.deleteOf("calls"), s.deleteOf("labels"), "DELETE FROM " + s.table("runs") + " WHERE id = ?"} {
				if _, err := tx.ExecContext(ctx, s.d.bind(q), string(id)); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
		if dropped {
			res.Deleted++
		}
	}
	return nil
}

// trim drops the calls of a run still due for it, and counts it.
func (s *Store) trim(ctx context.Context, id workflow.RunID, now time.Time, ret recorder.Retention, n *int) error {
	trimmed := false
	err := s.write(ctx, "trim runs", func(ctx context.Context, tx *sql.Conn) error {
		trimmed = false
		r, err := s.lockRun(ctx, tx, id)
		if err != nil || r == nil {
			return err
		}
		if t, _ := ret.Due(*r, now); !t {
			return nil
		}
		trimmed = true
		for _, q := range []string{s.deleteOf("calls"), "UPDATE " + s.table("runs") + " SET trimmed = 1 WHERE id = ?"} {
			if _, err := tx.ExecContext(ctx, s.d.bind(q), string(id)); err != nil {
				return err
			}
		}
		return nil
	})
	if err == nil && trimmed {
		*n++
	}
	return err
}

// load reads runs with their calls.
func (s *Store) load(ctx context.Context, ids []workflow.RunID) ([]recorder.Run, error) {
	var out []recorder.Run
	err := s.read(ctx, "load runs", func(ctx context.Context, tx *sql.Conn) error {
		out = make([]recorder.Run, 0, len(ids))
		for _, id := range ids {
			r, err := s.run(ctx, tx, id)
			if errors.Is(err, workflow.ErrNotFound) {
				continue // another prune took it
			}
			if err != nil {
				return err
			}
			out = append(out, r)
		}
		return nil
	})
	return out, err
}
