package sqlrecorder

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/recorder"
	"github.com/ubgo/workflow/recorder/sqlrecorder/internal/dbconn"
)

// headChunk bounds the ids of one Heads read.
const headChunk = 500

// Heads implements recorder.Store.
func (s *Store) Heads(ctx context.Context, ids []workflow.RunID) (map[workflow.RunID]recorder.Head, error) {
	out := make(map[workflow.RunID]recorder.Head, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	err := s.pool.Read(ctx, ctx, "read heads", func(ctx context.Context, tx *dbconn.Conn) error {
		clear(out)
		for part := range slices.Chunk(ids, headChunk) {
			args := make([]any, len(part))
			for i, id := range part {
				args[i] = string(id)
			}
			if err := tx.Rows(ctx, func(r dbconn.Scanner) error {
				var id, status string
				var h recorder.Head
				var seen int64
				err := r.Scan(&id, &status, &h.Version, &h.Instance, &h.Generation, &h.Attempt, &seen, &h.Synced)
				h.Status, h.At = workflow.RunStatus(status), fromNanos(seen)
				out[workflow.RunID(id)] = h
				return err
			}, "SELECT id, status, version, instance, generation, attempt, seen, synced FROM "+s.table("runs")+
				" WHERE id IN ("+marks(len(part))+")", args...); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// Run implements recorder.Store.
func (s *Store) Run(ctx context.Context, id workflow.RunID) (recorder.Run, error) {
	var r recorder.Run
	err := s.pool.Read(ctx, ctx, "read a run", func(ctx context.Context, tx *dbconn.Conn) (err error) {
		r, err = s.run(ctx, tx, id)
		return err
	})
	if err != nil {
		return recorder.Run{}, err
	}
	return r, nil
}

func (s *Store) run(ctx context.Context, tx *dbconn.Conn, id workflow.RunID) (recorder.Run, error) {
	r, err := scanRun(tx.Row(ctx, "SELECT "+runColumns.list()+" FROM "+s.table("runs")+" WHERE id = ?", string(id)))
	if errors.Is(err, sql.ErrNoRows) {
		return recorder.Run{}, fmt.Errorf("%w: run %s", workflow.ErrNotFound, id)
	}
	if err != nil {
		return recorder.Run{}, err
	}
	r.Calls, err = s.calls(ctx, tx, id)
	return r, err
}

// calls reads a run's calls, in order.
func (s *Store) calls(ctx context.Context, tx *dbconn.Conn, id workflow.RunID) ([]recorder.Call, error) {
	return s.callsOf(ctx, tx, id, "")
}

// lockedCalls is calls for a prune: it locks them, in the order every write
// does (byKey), so what it read is what is there until the transaction ends.
func (s *Store) lockedCalls(ctx context.Context, tx *dbconn.Conn, id workflow.RunID) ([]recorder.Call, error) {
	o := s.d.collate
	return s.callsOf(ctx, tx, id, " ORDER BY instance"+o+", attempt, ckey"+o+s.d.forUpdate)
}

func (s *Store) callsOf(ctx context.Context, tx *dbconn.Conn, id workflow.RunID, how string) ([]recorder.Call, error) {
	calls := []recorder.Call{}
	err := tx.Rows(ctx, func(r dbconn.Scanner) error {
		c, err := scanCall(r)
		calls = append(calls, c)
		return err
	}, "SELECT "+callColumns.list()+" FROM "+s.table("calls")+s.d.byRun+" WHERE run_id = ?"+how, string(id))
	recorder.SortCalls(calls)
	return calls, err
}

// Runs implements recorder.Store.
func (s *Store) Runs(ctx context.Context, q recorder.Query) (recorder.Page, error) {
	limit, err := q.Check()
	if err != nil {
		return recorder.Page{}, err
	}
	where, args := s.filter(q)
	if q.Cursor != "" {
		created, id, _ := recorder.DecodeCursor(q.Cursor)
		where = append(where, "(created < ? OR (created = ? AND id < ?))")
		args = append(args, nanos(created), nanos(created), string(id))
	}
	stmt := "SELECT " + runColumns.list() + " FROM " + s.table("runs")
	if len(where) > 0 {
		stmt += " WHERE " + strings.Join(where, " AND ")
	}
	stmt += fmt.Sprintf(" ORDER BY created DESC, id DESC LIMIT %d", limit+1)
	var p recorder.Page
	if err := s.pool.Read(ctx, ctx, "read runs", func(ctx context.Context, tx *dbconn.Conn) error {
		p.Runs = nil
		return tx.Rows(ctx, func(r dbconn.Scanner) error {
			run, err := scanRun(r)
			p.Runs = append(p.Runs, run)
			return err
		}, stmt, args...)
	}); err != nil {
		return recorder.Page{}, err
	}
	if len(p.Runs) > limit {
		p.Runs = p.Runs[:limit]
		p.Next = recorder.EncodeCursor(p.Runs[limit-1])
	}
	return p, nil
}

// filter is a query's filters as SQL conditions.
func (s *Store) filter(q recorder.Query) ([]string, []any) {
	var where []string
	var args []any
	if q.Flow != "" {
		where, args = append(where, "flow = ?"), append(args, fit(q.Flow))
	}
	if q.Source != "" {
		where, args = append(where, "source = ?"), append(args, fit(q.Source))
	}
	if len(q.Statuses) > 0 {
		where = append(where, "status IN ("+marks(len(q.Statuses))+")")
		for _, st := range q.Statuses {
			args = append(args, string(st))
		}
	}
	for _, k := range slices.Sorted(maps.Keys(q.Labels)) {
		where = append(where, "EXISTS (SELECT 1 FROM "+s.table("labels")+" l WHERE l.run_id = "+s.table("runs")+".id AND l.kh = ? AND l.vh = ?)")
		args = append(args, digest(k), digest(q.Labels[k]))
	}
	if !q.From.IsZero() {
		where, args = append(where, "created >= ?"), append(args, nanos(q.From))
	}
	if !q.To.IsZero() {
		where, args = append(where, "created < ?"), append(args, nanos(q.To))
	}
	return where, args
}
