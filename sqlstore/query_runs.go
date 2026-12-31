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

// Query implements backend.Querier: a page of runs by id, from one snapshot of
// the database. It locks nothing, so it holds up no write.
func (b *Backend) Query(ctx context.Context, q backend.RunQuery) (backend.RunPage, error) {
	var page backend.RunPage
	if q.Limit < 0 {
		return page, nil
	}
	err := b.s.read(ctx, laneWork, func(x *sqlTx) error {
		var err error
		page, err = x.query(q)
		return err
	})
	return page, err
}

// query reads a page of matching runs in chunks, without a lock. only are more
// conditions on the run row, which take no arguments.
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

// runFilter is what a query reads: the tables, the column with the run's id it is
// ordered by, and the conditions with their arguments.
type runFilter struct {
	from, id string
	where    []string
	args     []any
}

// and adds a condition and its arguments.
func (f *runFilter) and(cond string, args ...any) {
	f.where, f.args = append(f.where, cond), append(f.args, args...)
}

// matching is the filter of q and the conditions only.
func (s *Store) matching(q backend.RunQuery, only []string) *runFilter {
	f := &runFilter{from: "{runs} r", id: "id", where: slices.Clone(only)}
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

// byLabels adds the labels to f. The read goes by the label index: the rows of
// the first label, in the order of their runs, so the runs without it cost
// nothing. Every other label is one more look into the index per run found.
func (s *Store) byLabels(f *runFilter, labels map[string]string) {
	for i, k := range slices.Sorted(maps.Keys(labels)) {
		if i == 0 {
			f.from = "{run_labels} l JOIN {runs} r ON r.id = l.run"
			f.id = "l.run"
			f.and("l.name = ?", k)
			f.and("l.value = ?", labels[k])
		} else {
			f.and("id IN (SELECT run FROM {run_labels} WHERE name = ? AND value = ?)", k, labels[k])
		}
	}
}

// readFiltered reads the first n runs of f after the id, in the order of their ids.
func (x *sqlTx) readFiltered(f *runFilter, after string, n int) ([]backend.RunRow, error) {
	where := append([]string{"pruned = 0", f.id + " > ?"}, f.where...)
	q := "SELECT " + x.s.rowCols() + `
		FROM ` + f.from + `
		WHERE ` + strings.Join(where, " AND ") + `
		ORDER BY ` + f.id + `
		LIMIT ?`
	return queryAll(x, scanRow, q, slices.Concat([]any{after}, f.args, []any{n})...)
}

// labelsMatch reports whether have has every label of want.
func labelsMatch(have, want map[string]string) bool {
	for k, v := range want {
		if have[k] != v {
			return false
		}
	}
	return true
}

// Live implements backend.Lister: runs of the version that have not ended, by id.
func (b *Backend) Live(ctx context.Context, flow string, pin, n int) (out []workflow.RunID, err error) {
	if n = backend.UpTo(n); n == 0 {
		return nil, nil
	}
	err = b.s.read(ctx, laneWork, func(x *sqlTx) error {
		out, err = x.unended(flow, pin, "", "", n)
		return err
	})
	return out, err
}

// Done implements backend.Lister: the version's done runs, the latest end first.
// It sorts all of them, so it is for a check before a deploy, not for a page.
func (b *Backend) Done(ctx context.Context, flow string, pin, n int) (out []workflow.RunID, err error) {
	if n = backend.UpTo(n); n == 0 {
		return nil, nil
	}
	err = b.s.read(ctx, laneWork, func(x *sqlTx) error {
		q := `SELECT id
			FROM {runs}
			WHERE status = ? AND flow = ? AND pin = ? AND pruned = 0
			ORDER BY ended_at DESC, id
			LIMIT ?`
		out, err = queryAll(x, scanOne[journal.RunID], q, string(journal.RunDone), flow, pin, n)
		return err
	})
	return out, err
}
