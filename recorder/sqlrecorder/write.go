package sqlrecorder

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/recorder"
)

// PutRun implements recorder.Store: the row is read under a lock, merged by
// recorder.MergeRun and written back in one transaction.
func (s *Store) PutRun(ctx context.Context, w recorder.Run) error {
	if w.ID == "" {
		return fmt.Errorf("%w: sqlrecorder: a run write needs an id", workflow.ErrMisuse)
	}
	if err := checkRun(w); err != nil {
		return err
	}
	w = fitRun(w)
	return s.write(ctx, "put run", func(ctx context.Context, tx *conn) error {
		old, err := s.lockRun(ctx, tx, w.ID)
		if err != nil {
			return err
		}
		r := recorder.MergeRun(old, w)
		args, err := runArgs(r)
		if err != nil {
			return err
		}
		if old == nil {
			if _, err := tx.exec(ctx, "INSERT INTO "+s.table("runs")+" ("+runCols+") VALUES ("+marks(24)+")", args...); err != nil {
				return err
			}
			// then lock the calls written before the run: an orphan prune
			// that holds them is done with them first, and one that comes
			// after waits, and then sees the run. The row goes first, as in
			// every write that takes both.
			err = s.lockCalls(ctx, tx, w.ID)
		} else {
			_, err = tx.exec(ctx, "UPDATE "+s.table("runs")+" SET flow = ?, rkey = ?, version = ?, instance = ?, "+
				"generation = ?, attempt = ?, labels = ?, source = ?, status = ?, err_msg = ?, err_code = ?, output = ?, output_size = ?, "+
				"output_codec = ?, input = ?, input_size = ?, input_codec = ?, created = ?, ended = ?, seen = ?, copied = ?, synced = ?, trimmed = ? "+
				"WHERE id = ?", append(args[1:], args[0])...)
		}
		if err != nil {
			return err
		}
		if r.Labels != nil && (old == nil || old.Labels == nil) {
			return s.putLabels(ctx, tx, r.ID, r.Labels)
		}
		return nil
	})
}

// lockRun reads a run row for a write; nil when there is none.
func (s *Store) lockRun(ctx context.Context, tx *conn, id workflow.RunID) (*recorder.Run, error) {
	row := tx.row(ctx, "SELECT "+runCols+" FROM "+s.table("runs")+" WHERE id = ?"+s.d.forUpdate, string(id))
	r, err := scanRun(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &r, nil
}

// lockCalls locks the calls of a run, in the order PutCalls does (byKey).
func (s *Store) lockCalls(ctx context.Context, tx *conn, run workflow.RunID) error {
	o := s.d.collate
	return tx.rows(ctx, func(scanner) error { return nil }, "SELECT ckey FROM "+s.table("calls")+s.d.byRun+" WHERE run_id = ? ORDER BY instance"+
		o+", attempt, ckey"+o+s.d.forUpdate, string(run))
}

// lockRunless makes the writes of calls whose run has no row, and the prune
// of such calls, take turns, one run at a time. Only Postgres needs it:
// there a read does not show, or wait for, a call that is not committed.
func (s *Store) lockRunless(ctx context.Context, tx *conn, run workflow.RunID) error {
	if s.d.name != Postgres.name {
		return nil
	}
	return s.advisory(ctx, tx, "calls:"+s.prefix+string(run))
}

// lockRunID locks a run row without reading it, and reports whether there is
// one.
func (s *Store) lockRunID(ctx context.Context, tx *conn, id workflow.RunID) (bool, error) {
	var got string
	err := tx.row(ctx, "SELECT id FROM "+s.table("runs")+" WHERE id = ?"+s.d.forUpdate, string(id)).Scan(&got)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

// putLabels writes a run's labels, once: they name the run for good.
func (s *Store) putLabels(ctx context.Context, tx *conn, id workflow.RunID, labels map[string]string) error {
	for _, k := range slices.Sorted(maps.Keys(labels)) {
		if _, err := tx.exec(ctx, "INSERT INTO "+s.table("labels")+" (run_id, kh, vh, k, v) VALUES (?, ?, ?, ?, ?)",
			string(id), digest(k), digest(labels[k]), clean(k), clean(labels[k])); err != nil {
			return err
		}
	}
	return nil
}

// callsPerWrite bounds the calls one transaction writes.
const callsPerWrite = 500

// PutCalls implements recorder.Store: each call is read under a lock,
// merged by recorder.MergeCall and written back, callsPerWrite in one
// transaction.
func (s *Store) PutCalls(ctx context.Context, run workflow.RunID, calls []recorder.Call) error {
	if run == "" {
		return fmt.Errorf("%w: sqlrecorder: a call write needs a run id", workflow.ErrMisuse)
	}
	if len(calls) == 0 {
		return nil
	}
	calls = slices.Clone(calls)
	for i := range calls {
		calls[i].Run, calls[i].Key = run, fit(calls[i].Key)
		if err := checkCall(calls[i]); err != nil {
			return err
		}
	}
	slices.SortStableFunc(calls, byKey)
	ctx, cancel := s.limit(ctx)
	defer cancel()
	for part := range slices.Chunk(calls, callsPerWrite) {
		if err := s.write(ctx, "put calls", func(ctx context.Context, tx *conn) error { return s.putCalls(ctx, tx, run, part) }); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) putCalls(ctx context.Context, tx *conn, run workflow.RunID, calls []recorder.Call) error {
	// The run row is locked first, when there is one, as every write does.
	untrim := "UPDATE " + s.table("runs") + " SET trimmed = 0 WHERE id = ? AND trimmed <> 0"
	has, err := s.lockRunID(ctx, tx, run)
	if err != nil {
		return err
	}
	if has {
		// calls came back to a trimmed run (it ran again, or was copied
		// again): a later prune trims them again.
		_, err = tx.exec(ctx, untrim, string(run))
	} else {
		err = s.lockRunless(ctx, tx, run)
	}
	if err != nil {
		return err
	}
	for _, w := range calls {
		if err := s.putCall(ctx, tx, w); err != nil {
			return err
		}
	}
	if has {
		return nil
	}
	// The run's first row may have landed since: looked for again under its
	// lock, now that the calls stand, it makes this write and a prune of the
	// run wait for one another. Either may hold what the other wants, which
	// is a deadlock, and one of them starts again.
	if has, err = s.lockRunID(ctx, tx, run); err != nil || !has {
		return err
	}
	_, err = tx.exec(ctx, untrim, string(run))
	return err
}

// byKey orders the calls of one run by their key's bytes. Writes that lock
// several calls all do it in this order, so two do not each hold a call the
// other waits for.
func byKey(a, b recorder.Call) int {
	return cmp.Or(cmp.Compare(a.Instance, b.Instance), cmp.Compare(a.Attempt, b.Attempt), cmp.Compare(a.Key, b.Key))
}

func (s *Store) putCall(ctx context.Context, tx *conn, w recorder.Call) error {
	row := tx.row(ctx, "SELECT "+callCols+" FROM "+s.table("calls")+
		" WHERE run_id = ? AND instance = ? AND attempt = ? AND ckey = ?"+s.d.forUpdate, string(w.Run), w.Instance, w.Attempt, w.Key)
	old, err := scanCall(row)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		_, err = tx.exec(ctx, "INSERT INTO "+s.table("calls")+" ("+callCols+") VALUES ("+marks(22)+")", callArgs(w)...)
		return err
	case err != nil:
		return err
	}
	c := recorder.MergeCall(&old, w)
	args := callArgs(c)
	_, err = tx.exec(ctx, "UPDATE "+s.table("calls")+" SET cid = ?, kind = ?, action = ?, status = ?, child = ?, "+
		"tries = ?, snoozes = ?, output = ?, output_size = ?, output_codec = ?, err_msg = ?, err_code = ?, started = ?, ended = ?, "+
		"seq = ?, seen = ?, unknown_outcome = ?, unsure = ? WHERE run_id = ? AND instance = ? AND attempt = ? AND ckey = ?", append(args[4:], args[:4]...)...)
	return err
}
