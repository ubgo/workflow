package sqlrecorder

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/recorder"
	"github.com/ubgo/workflow/recorder/sqlrecorder/internal/dbconn"
)

// A prune deletes the calls it read, one by one, and never "the calls of this
// run": a call that another write slipped in between is then left standing,
// where the next prune finds it, whatever the locks around it miss.

// errLeft is that a run had calls its prune did not read.
var errLeft = errors.New("a call was written while it was pruned; the next prune takes it")

// taken is a call a prune read, under a lock: its key and its state.
type taken struct {
	instance string
	attempt  int
	key      string
	seen     int64
}

// takenPerDelete bounds the calls one DELETE names.
const takenPerDelete = 150

// take locks the run's calls, in the order every write does (byKey), and
// reads which they are, up to limit; 0: all.
func (s *Store) take(ctx context.Context, tx *dbconn.Conn, run workflow.RunID, limit int) ([]taken, error) {
	o, most := s.d.collate, ""
	if limit > 0 {
		most = fmt.Sprintf(" LIMIT %d", limit)
	}
	return s.takeThose(ctx, tx, "SELECT instance, attempt, ckey, seen FROM "+s.table("calls")+s.d.byRun+" WHERE run_id = ? ORDER BY instance"+o+", attempt, ckey"+o+most+s.d.forUpdate, string(run))
}

// takeThose reads which calls a query finds.
func (s *Store) takeThose(ctx context.Context, tx *dbconn.Conn, query string, args ...any) (out []taken, err error) {
	err = tx.Rows(ctx, func(r dbconn.Scanner) error {
		var c taken
		err := r.Scan(&c.instance, &c.attempt, &c.key, &c.seen)
		out = append(out, c)
		return err
	}, query, args...)
	return out, err
}

// takenOf is what take would have read of calls.
func takenOf(calls []recorder.Call) []taken {
	out := make([]taken, len(calls))
	for i, c := range calls {
		out[i] = taken{c.Instance, c.Attempt, c.Key, nanos(c.At)}
	}
	return out
}

// deleteTaken deletes exactly the calls taken.
func (s *Store) deleteTaken(ctx context.Context, tx *dbconn.Conn, run workflow.RunID, calls []taken) error {
	size := takenPerDelete
	if s.d.name == SQLite.name {
		size = 1 // it would hold each row of the run against each name; and a statement costs it no trip
	}
	for part := range slices.Chunk(calls, size) {
		args := []any{string(run)}
		for _, c := range part {
			args = append(args, c.instance, c.attempt, c.key, c.seen)
		}
		each := strings.TrimSuffix(strings.Repeat("(instance = ? AND attempt = ? AND ckey = ? AND seen = ?) OR ", len(part)), " OR ")
		res, err := tx.Do(ctx, s.deleteOf("calls")+" AND ("+each+")", args...)
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil || n != int64(len(part)) {
			return errors.Join(errLeft, err)
		}
	}
	return nil
}

// noneLeft fails when the run still has a call.
func (s *Store) noneLeft(ctx context.Context, tx *dbconn.Conn, run workflow.RunID) error {
	left, err := s.take(ctx, tx, run, 1)
	if err == nil && len(left) > 0 {
		err = errLeft
	}
	return err
}
