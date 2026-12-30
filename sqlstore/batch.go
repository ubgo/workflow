package sqlstore

import (
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/internal/decl"
)

// A claim reads its runs in one statement, their records in another, and on
// Postgres writes their rows in one more, in place of a few round trips per
// run: a worker claims alone, so those would bound all its slots together.

// aheadRow is a run's row and records as readAhead read them.
type aheadRow struct {
	blob []byte
	meta *rowMeta
	recs map[int64][]byte
}

// readAhead reads what lockDue locked, id and lockCols, and the records of those
// runs, for the Run calls to come. It answers their ids in the order read.
func (x *sqlTx) readAhead(rows *sql.Rows) (ids []journal.RunID, err error) {
	defer rows.Close()
	x.ahead = map[journal.RunID]*aheadRow{}
	for rows.Next() {
		var id journal.RunID
		blob, m, err := scanLocked(rows.Scan, &id)
		if err != nil {
			return nil, err
		}
		if m == nil { // pruned since
			continue
		}
		ids = append(ids, id)
		x.ahead[id] = &aheadRow{blob: blob, meta: m, recs: map[int64][]byte{}}
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil || len(ids) == 0 {
		return nil, err
	}
	s := x.s
	args := padded(ids)
	recs, err := x.tx.QueryContext(x.ctx, s.sql("SELECT run, rev, data FROM "+s.name(tblRecords)+" WHERE run IN ("+marks(len(args))+")"), args...)
	if err != nil {
		return nil, err
	}
	defer recs.Close()
	for recs.Next() {
		var id journal.RunID
		var rev int64
		var data []byte
		if err := recs.Scan(&id, &rev, &data); err != nil {
			return nil, err
		}
		if a := x.ahead[id]; a != nil {
			a.recs[rev] = data
		}
	}
	return ids, recs.Err()
}

// padded is ids as arguments, the last one repeated until their number is a
// power of two: a connection keeps the plan of each statement text, and there
// are few of those then.
func padded(ids []journal.RunID) []any {
	n := 1
	for n < len(ids) {
		n *= 2
	}
	args := make([]any, n)
	for i := range args {
		args[i] = string(ids[min(i, len(ids)-1)])
	}
	return args
}

// flushRows writes the row updates writeRow kept (sqlTx.together), a power of
// two of them to a statement.
func (x *sqlTx) flushRows() error {
	for len(x.rowsLeft) > 0 {
		n := 1
		for 2*n <= min(len(x.rowsLeft), maxRowsWritten) {
			n *= 2
		}
		args := make([]any, 0, n*runRowCols)
		for _, r := range x.rowsLeft[:n] {
			args = append(args, r.vals...)
		}
		if _, err := x.tx.ExecContext(x.ctx, x.s.sql(x.rowsLeft[0].updateMany(x.s.name(tblRuns), n)), args...); err != nil {
			return fmt.Errorf("sqlstore: write %d runs: %w", n, err)
		}
		x.rowsLeft = x.rowsLeft[n:]
	}
	return nil
}

// maxRowsWritten keeps a statement's arguments well under Postgres's 65,535.
const maxRowsWritten = 256

// runKinds are the kinds of the columns of the table of runs.
var runKinds = func() map[string]decl.Kind {
	kinds := map[string]decl.Kind{}
	for _, c := range runsTable().Cols {
		kinds[c.Name] = c.Kind
	}
	return kinds
}()

// updateMany is update for n rows, on Postgres. Every value names its type,
// since a VALUES list has none of its own.
func (r *rowVals) updateMany(table string, n int) string {
	const key = runRowCols - 1
	sets, vals := make([]string, key), make([]string, runRowCols)
	for i, c := range r.names {
		typ := "TEXT"
		switch runKinds[c] {
		case decl.Int:
			typ = "BIGINT"
		case decl.Blob:
			typ = "BYTEA"
		}
		vals[i] = "CAST(? AS " + typ + ")"
		if i < key {
			sets[i] = c + " = v." + c
		}
	}
	row := "(" + strings.Join(vals, ", ") + ")"
	return "UPDATE " + table + " r SET " + strings.Join(sets, ", ") + " FROM (VALUES " + strings.TrimSuffix(strings.Repeat(row+", ", n), ", ") +
		") v(" + strings.Join(r.names[:], ", ") + ") WHERE r.id = v." + r.names[key]
}
