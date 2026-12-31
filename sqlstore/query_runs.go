package sqlstore

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// Query implements backend.Querier: a page of runs by id, from one snapshot of
// the database. It locks nothing, so it holds up no write. The runs it cannot read are
// in a *backend.DamagedError beside the page.
func (b *Backend) Query(ctx context.Context, q backend.RunQuery) (backend.RunPage, error) {
	var page backend.RunPage
	if q.Limit < 0 {
		return page, nil
	}
	var bad damagedRuns
	err := b.s.read(ctx, laneWork, func(x *sqlTx) error {
		var err error
		page, bad, err = x.query(q)
		return err
	})
	if err == nil {
		err = bad.err()
	}
	return page, err
}

// damagedRuns are the runs that a call could not read, as it met them.
type damagedRuns []*unreadableError

// err is the error that names them; nil when there are none.
func (d damagedRuns) err() error {
	if len(d) == 0 {
		return nil
	}
	slices.SortFunc(d, func(a, b *unreadableError) int { return strings.Compare(string(a.run), string(b.run)) })
	e := &backend.DamagedError{}
	why := make([]error, len(d))
	for i, bad := range d {
		e.Names, why[i] = append(e.Names, string(bad.run)), bad
	}
	e.Err = errors.Join(why...)
	return e
}

// query reads a page of matching runs in chunks, without a lock, and the runs among
// them it cannot read, which do not count for the limit. only are more conditions on
// the run row, which take no arguments.
func (x *sqlTx) query(q backend.RunQuery, only ...string) (page backend.RunPage, bad damagedRuns, err error) {
	f := x.s.matching(q, only)
	chunk := 200
	if q.Limit > 0 {
		chunk = q.Limit + 1
	}
	after := string(q.After)
	for {
		got, err := x.readFiltered(f, after, chunk)
		if err != nil {
			return page, nil, err
		}
		for _, r := range got {
			after = string(r.row.ID)
			if r.bad == nil && !labelsMatch(r.row.Labels, q.Labels) {
				continue
			}
			if q.Limit > 0 && len(page.Runs) == q.Limit { // the next page begins with r, read or not
				page.Next = page.Runs[len(page.Runs)-1].ID
				return page, bad, nil
			}
			if r.bad != nil {
				bad = append(bad, r.bad)
				continue
			}
			page.Runs = append(page.Runs, r.row)
		}
		if len(got) < chunk {
			return page, bad, nil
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

// foundRun is a run that a query found: its row, or only its ID and why the rest
// cannot be read.
type foundRun struct {
	row backend.RunRow
	bad *unreadableError
}

func scanFound(sc scanner) (f foundRun, err error) {
	f.row, err = scanRow(sc)
	if errors.As(err, &f.bad) {
		err = nil
	}
	return f, err
}

// readFiltered reads the first n runs of f after the id, in the order of their ids.
func (x *sqlTx) readFiltered(f *runFilter, after string, n int) ([]foundRun, error) {
	where := append([]string{"pruned = 0", f.id + " > ?"}, f.where...)
	q := "SELECT " + x.s.rowCols() + `
		FROM ` + f.from + `
		WHERE ` + strings.Join(where, " AND ") + `
		ORDER BY ` + f.id + `
		LIMIT ?`
	return queryAll(x, scanFound, q, slices.Concat([]any{after}, f.args, []any{n})...)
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
