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
)

// headChunk bounds the ids of one Heads read.
const headChunk = 500

// Heads implements recorder.Store.
func (s *Store) Heads(ctx context.Context, ids []workflow.RunID) (map[workflow.RunID]recorder.Head, error) {
	out := make(map[workflow.RunID]recorder.Head, len(ids))
	for start := 0; start < len(ids); start += headChunk {
		part := ids[start:min(start+headChunk, len(ids))]
		args := make([]any, len(part))
		for i, id := range part {
			args[i] = string(id)
		}
		rows, err := s.db.QueryContext(ctx, s.d.bind("SELECT id, status, version, instance, generation, attempt, seen, synced FROM "+s.table("runs")+
			" WHERE id IN ("+marks(len(part))+")"), args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var id, status string
			var h recorder.Head
			var seen int64
			if err := rows.Scan(&id, &status, &h.Version, &h.Instance, &h.Generation, &h.Attempt, &seen, &h.Synced); err != nil {
				rows.Close()
				return nil, err
			}
			h.Status, h.At = workflow.RunStatus(status), fromNanos(seen)
			out[workflow.RunID(id)] = h
		}
		if err := closeRows(rows); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// Run implements recorder.Store.
func (s *Store) Run(ctx context.Context, id workflow.RunID) (recorder.Run, error) {
	return s.run(ctx, s.db, id)
}

func (s *Store) run(ctx context.Context, q querier, id workflow.RunID) (recorder.Run, error) {
	r, err := scanRun(q.QueryRowContext(ctx, s.d.bind("SELECT "+runCols+" FROM "+s.table("runs")+" WHERE id = ?"), string(id)))
	if errors.Is(err, sql.ErrNoRows) {
		return recorder.Run{}, fmt.Errorf("%w: sqlrecorder: run %s", workflow.ErrNotFound, id)
	}
	if err != nil {
		return recorder.Run{}, err
	}
	r.Calls, err = s.calls(ctx, q, id)
	return r, err
}

type querier interface {
	QueryContext(ctx context.Context, q string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, q string, args ...any) *sql.Row
}

// calls reads a run's calls, in order.
func (s *Store) calls(ctx context.Context, q querier, id workflow.RunID) ([]recorder.Call, error) {
	rows, err := q.QueryContext(ctx, s.d.bind("SELECT "+callCols+" FROM "+s.table("calls")+" WHERE run_id = ?"), string(id))
	if err != nil {
		return nil, err
	}
	calls := []recorder.Call{}
	for rows.Next() {
		c, err := scanCall(rows)
		if err != nil {
			rows.Close()
			return nil, err
		}
		calls = append(calls, c)
	}
	if err := closeRows(rows); err != nil {
		return nil, err
	}
	recorder.SortCalls(calls)
	return calls, nil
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
	stmt := "SELECT " + runCols + " FROM " + s.table("runs")
	if len(where) > 0 {
		stmt += " WHERE " + strings.Join(where, " AND ")
	}
	stmt += fmt.Sprintf(" ORDER BY created DESC, id DESC LIMIT %d", limit+1)
	rows, err := s.db.QueryContext(ctx, s.d.bind(stmt), args...)
	if err != nil {
		return recorder.Page{}, err
	}
	var p recorder.Page
	for rows.Next() {
		r, err := scanRun(rows)
		if err != nil {
			rows.Close()
			return recorder.Page{}, err
		}
		p.Runs = append(p.Runs, r)
	}
	if err := closeRows(rows); err != nil {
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

func closeRows(rows *sql.Rows) error {
	err := rows.Err()
	if cerr := rows.Close(); err == nil {
		err = cerr
	}
	return err
}
