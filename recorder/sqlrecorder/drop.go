package sqlrecorder

import (
	"context"
	"errors"
	"fmt"
	"reflect"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/recorder"
	"github.com/ubgo/workflow/recorder/sqlrecorder/internal/dbconn"
)

// runs deletes the runs due for it, handing each batch to the retention's
// Archive first.
func (p *pruning) runs(ctx context.Context) error {
	return p.pass(func(after mark) ([]mark, error) { return p.due(ctx, false, after) }, func(ids []workflow.RunID) error {
		if p.ret.Archive == nil {
			return p.each(ctx, ids, func(ctx context.Context, id workflow.RunID) error { return p.drop(ctx, id, nil) })
		}
		handed, err := p.hand(ctx, ids)
		if err != nil {
			return err
		}
		// what the archive took is deleted though ctx ended, so it is not
		// handed over again
		ctx, cancel := p.s.pool.Outlive(ctx)
		defer cancel()
		return p.each(ctx, ids, func(ctx context.Context, id workflow.RunID) error {
			if r, ok := handed[id]; ok {
				return p.drop(ctx, id, &r)
			}
			return nil
		})
	})
}

// hand gives runs to the retention's Archive and returns what it took.
func (p *pruning) hand(ctx context.Context, ids []workflow.RunID) (map[workflow.RunID]recorder.Run, error) {
	handed := map[workflow.RunID]recorder.Run{}
	var runs []recorder.Run
	if err := p.each(ctx, ids, func(ctx context.Context, id workflow.RunID) error {
		var r recorder.Run
		err := p.s.pool.Load(ctx, "load run "+string(id), func(ctx context.Context, tx *dbconn.Conn) (err error) {
			r, err = p.s.run(ctx, tx, id)
			return err
		})
		if errors.Is(err, workflow.ErrNotFound) {
			return nil // another prune took it
		}
		if err == nil {
			runs = append(runs, r)
			handed[id] = r.Clone() // Archive may change what it is handed
		}
		return tooSlow(ctx, err)
	}); err != nil || len(runs) == 0 {
		return nil, err
	}
	err := ctx.Err()
	if err == nil {
		err = p.ret.Archive(ctx, runs)
	}
	if err != nil {
		return nil, fmt.Errorf("sqlrecorder: archive: %w", err)
	}
	p.res.Archived += len(runs)
	return handed, nil
}

// drop deletes a run still due for it, and as the archive took it, if one
// did, and counts it.
func (p *pruning) drop(ctx context.Context, id workflow.RunID, handed *recorder.Run) error {
	s, dropped := p.s, false
	err := s.pool.Write(ctx, "prune run "+string(id), func(ctx context.Context, tx *dbconn.Conn) error {
		dropped = false
		r, err := s.lockRun(ctx, tx, id)
		if err != nil || r == nil {
			return err
		}
		if _, d := p.ret.Due(*r, p.now); !d {
			return nil // written meanwhile: no longer due
		}
		// a write of calls that found no row of the run, and has not committed,
		// is waited for: here on Postgres, by the locking read on MySQL
		if err := s.lockRunless(ctx, tx, id); err != nil {
			return err
		}
		var calls []taken
		if s.archiveTable || handed != nil {
			// the run as it stands under the lock, with its newest calls
			if r.Calls, err = s.lockedCalls(ctx, tx, id); err != nil {
				return err
			}
			calls = takenOf(r.Calls)
		} else if calls, err = s.take(ctx, tx, id, 0); err != nil {
			return err
		}
		if handed != nil && !reflect.DeepEqual(r, handed) {
			return nil // written since Archive took it: handed over again
		}
		if s.archiveTable {
			if err := s.archive(ctx, tx, *r); err != nil {
				return err
			}
		}
		if err := s.deleteTaken(ctx, tx, id, calls); err != nil {
			return err
		}
		if err := s.noneLeft(ctx, tx, id); err != nil {
			return err
		}
		dropped = true
		return tx.Of(ctx, id, s.deleteOf("labels"), "DELETE FROM "+s.table("runs")+" WHERE id = ?")
	})
	if err == nil && dropped {
		p.res.Deleted++
	}
	return tooSlow(ctx, err)
}

// tooSlow is err, and what to do when the write timeout, not ctx, ended it: the
// next Prune sends the same run again, so one that is too big never goes. Its
// commit may have landed, so it does not say that the run is still there.
func tooSlow(ctx context.Context, err error) error {
	if ctx.Err() != nil || !errors.Is(err, dbconn.ErrSlow) {
		return err
	}
	return fmt.Errorf("%w (if this comes at every prune, the run is too big for the write timeout: raise it with WithWriteTimeout)", err)
}

// calls drops the calls of the runs due for it.
func (p *pruning) calls(ctx context.Context) error {
	return p.pass(func(after mark) ([]mark, error) { return p.due(ctx, true, after) },
		func(ids []workflow.RunID) error { return p.each(ctx, ids, p.trim) })
}

// trimPart is how many calls of a run one transaction of trim drops, so a run
// with any number of them is trimmed within the write timeout of each.
const trimPart = 5000

// trim drops the calls of a run still due for it, and counts it.
func (p *pruning) trim(ctx context.Context, id workflow.RunID) error {
	s, more := p.s, true
	for more {
		trimmed := false
		if err := s.pool.Write(ctx, "trim run "+string(id), func(ctx context.Context, tx *dbconn.Conn) (err error) {
			trimmed, more, err = p.trimSome(ctx, tx, id)
			return err
		}); err != nil {
			return err
		}
		if trimmed {
			p.res.Trimmed++
		}
	}
	return nil
}

// trimSome drops up to trimPart calls, and marks the run once none is left.
func (p *pruning) trimSome(ctx context.Context, tx *dbconn.Conn, id workflow.RunID) (trimmed, more bool, err error) {
	s := p.s
	r, err := s.lockRun(ctx, tx, id)
	if err != nil || r == nil {
		return false, false, err
	}
	if t, _ := p.ret.Due(*r, p.now); !t {
		return false, false, nil
	}
	if err := s.lockRunless(ctx, tx, id); err != nil {
		return false, false, err
	}
	calls, err := s.take(ctx, tx, id, trimPart)
	if err != nil {
		return false, false, err
	}
	if err := s.deleteTaken(ctx, tx, id, calls); err != nil {
		return false, false, err
	}
	if len(calls) == trimPart {
		return false, true, nil
	}
	if err := s.noneLeft(ctx, tx, id); err != nil {
		return false, false, err
	}
	return true, false, tx.Of(ctx, id, "UPDATE "+s.table("runs")+" SET trimmed = 1 WHERE id = ?")
}

// deleteOf is the SQL that deletes a run's rows of calls or labels.
func (s *Store) deleteOf(table string) string {
	if s.d.byRun != "" {
		return "DELETE t FROM " + s.table(table) + " t" + s.d.byRun + " WHERE run_id = ?"
	}
	return "DELETE FROM " + s.table(table) + " WHERE run_id = ?"
}
