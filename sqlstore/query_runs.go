package sqlstore

import (
	"context"
	"maps"
	"slices"
	"strings"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// Query implements backend.Querier: a page by id, read in one snapshot
// that takes no write lock (on SQLite a write transaction would hold the
// database's write lock through the whole scan). Labels are read from the
// label index.
func (b *Backend) Query(ctx context.Context, q backend.RunQuery) (backend.RunPage, error) {
	var page backend.RunPage
	err := b.s.read(ctx, laneWork, func(_ context.Context, x *sqlTx) error {
		var err error
		page, err = x.query(q)
		return err
	})
	return page, err
}

// query reads a page of matching runs, without a lock and in chunks. only are
// more conditions on the run row, without arguments.
func (x *sqlTx) query(q backend.RunQuery, only ...string) (backend.RunPage, error) {
	var page backend.RunPage
	f := x.s.matching(q, only)
	chunk := 200
	if q.Limit > 0 {
		chunk = q.Limit + 1
	}
	after := string(q.After)
	for {
		got, err := x.readFiltered(f, after, chunk)
		if err != nil {
			return page, err
		}
		for _, r := range got {
			after = string(r.ID)
			if !labelsMatch(r.Labels, q.Labels) {
				continue
			}
			if q.Limit > 0 && len(page.Runs) == q.Limit {
				page.Next = page.Runs[len(page.Runs)-1].ID
				return page, nil
			}
			page.Runs = append(page.Runs, r)
		}
		if len(got) < chunk {
			return page, nil
		}
	}
}

// runFilter is what a query reads: the tables, the column of the run's id it
// goes by, and its conditions with their arguments.
type runFilter struct {
	from, id string
	where    []string
	args     []any
}

func (f *runFilter) and(cond string, args ...any) {
	f.where, f.args = append(f.where, cond), append(f.args, args...)
}

// matching is the filter of q and the conditions only.
func (s *Store) matching(q backend.RunQuery, only []string) *runFilter {
	f := &runFilter{from: s.name(tblRuns) + " r", id: "id", where: slices.Clone(only)}
	if q.Flow != "" {
		f.and("flow = ?", q.Flow)
	}
	if len(q.Statuses) > 0 {
		f.and("status IN (" + marks(len(q.Statuses)) + ")")
		for _, st := range q.Statuses {
			f.args = append(f.args, string(st))
		}
	}
	if !q.EndedBefore.IsZero() { // ended, and before the cut-off (an unended run stores 0)
		f.and("ended_at > 0")
		f.and("ended_at < ?", nanos(q.EndedBefore))
	}
	s.byLabels(f, q.Labels)
	return f
}

// byLabels adds the labels to f. A query by labels is driven by the label
// index: the first label's rows, in run order, joined to their runs, so the
// read never walks the runs that lack it (a plain scan by id did, on SQLite;
// 6.9). Any other label is one more probe of the index per run found.
func (s *Store) byLabels(f *runFilter, labels map[string]string) {
	for i, k := range slices.Sorted(maps.Keys(labels)) {
		if i == 0 {
			f.from = s.name(tblLabels) + " l JOIN " + s.name(tblRuns) + " r ON r.id = l.run"
			f.id = "l.run"
			f.and("l.name = ?", k)
			f.and("l.value = ?", labels[k])
		} else {
			f.and("id IN (SELECT run FROM "+s.name(tblLabels)+" WHERE name = ? AND value = ?)", k, labels[k])
		}
	}
}

// readFiltered reads the first n runs of f after the id, in the order of their ids.
func (x *sqlTx) readFiltered(f *runFilter, after string, n int) ([]backend.RunRow, error) {
	where := append([]string{"pruned = 0", f.id + " > ?"}, f.where...)
	rows, err := x.tx.QueryContext(x.ctx, x.s.sql("SELECT "+x.s.rowCols()+" FROM "+f.from+" WHERE "+strings.Join(where, " AND ")+" ORDER BY "+f.id+" LIMIT ?"),
		slices.Concat([]any{after}, f.args, []any{n})...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var got []backend.RunRow
	for rows.Next() {
		r, err := scanRow(rows)
		if err != nil {
			return nil, err
		}
		got = append(got, r)
	}
	return got, rows.Err()
}

func labelsMatch(have, want map[string]string) bool {
	for k, v := range want {
		if have[k] != v {
			return false
		}
	}
	return true
}

// Live implements backend.Lister.
func (b *Backend) Live(ctx context.Context, flow string, pin, n int) (out []workflow.RunID, err error) {
	if n <= 0 {
		return nil, nil
	}
	err = b.s.read(ctx, laneWork, func(_ context.Context, x *sqlTx) error {
		ids, err := x.unended(flow, pin, "", "", n)
		for _, id := range ids {
			out = append(out, workflow.RunID(id))
		}
		return err
	})
	return out, err
}

// Done implements backend.Lister. It sorts every done run of the version.
func (b *Backend) Done(ctx context.Context, flow string, pin, n int) (out []workflow.RunID, err error) {
	if n <= 0 {
		return nil, nil
	}
	err = b.s.read(ctx, laneWork, func(_ context.Context, x *sqlTx) error {
		ids, err := x.strings("SELECT id FROM "+x.s.name(tblRuns)+" WHERE status = ? AND flow = ? AND pin = ? AND pruned = 0 ORDER BY ended_at DESC, id LIMIT ?",
			string(journal.RunDone), flow, pin, n)
		for _, id := range ids {
			out = append(out, workflow.RunID(id))
		}
		return err
	})
	return out, err
}
