package sqlstore

import (
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/internal/dbx"
	"github.com/ubgo/workflow/sqlstore/internal/decl"
)

// A claim reads its runs in one statement, their records in another, and on
// Postgres writes their rows in one more. A worker makes one claim at a time, so a
// few round trips for each run would hold up all its slots.

// aheadRow is a run's row and records as readAhead read them.
type aheadRow struct {
	blob []byte
	core *core // blob decoded, for the first Run; nil when it does not decode
	meta *rowMeta
	recs map[int64][]byte
	bad  *unreadableError // why Run fails; of a row or a record with a number column that holds none
}

// decoded hands out the decoded state once: what loads the run changes it.
func (a *aheadRow) decoded() *core {
	if a == nil {
		return nil
	}
	c := a.core
	a.core = nil
	return c
}

// readAhead reads the rows lockDue locked, lockCols, and the records of those
// runs, for the Run calls to come. It closes rows and answers their ids in order.
func (x *sqlTx) readAhead(rows *sql.Rows) (ids []journal.RunID, err error) {
	defer rows.Close()
	var saved []journal.RunID // the runs that have records
	x.ahead = map[journal.RunID]*aheadRow{}
	for rows.Next() {
		id, blob, m, err := scanLocked(rows)
		if bad := (*unreadableError)(nil); errors.As(err, &bad) {
			ids, x.ahead[id] = append(ids, id), &aheadRow{bad: bad}
			continue
		}
		if err != nil {
			return nil, err
		}
		if m == nil { // pruned since
			continue
		}
		ids = append(ids, id)
		a := &aheadRow{blob: blob, meta: m, recs: map[int64][]byte{}}
		if c, err := decode(blob); err == nil { // Run says what is wrong with one that does not
			a.core = c
			if c.saved() {
				saved = append(saved, id)
			}
		}
		x.ahead[id] = a
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return nil, err
	}
	return ids, x.recordsAhead(saved)
}

// recordsAhead reads the records of ids for loadRecords. On Postgres each run is a
// probe of the index of its own: a list of ids is planned by the average number of
// records of a run, and beside a few long histories that plan reads the whole table
// at every claim.
func (x *sqlTx) recordsAhead(ids []journal.RunID) error {
	if len(ids) == 0 {
		return nil
	}
	args := padded(ids)
	q := "SELECT run, rev, data FROM {records} WHERE run IN (" + marks(len(args)) + ")"
	if x.s.pg() {
		for i := len(ids); i < len(args); i++ {
			args[i] = nil // a repeated id would be read again
		}
		q = `SELECT v.id, r.rev, r.data
	FROM (VALUES ` + strings.TrimSuffix(strings.Repeat("(CAST(? AS TEXT)), ", len(args)), ", ") + `) v(id),
		LATERAL (SELECT rev, data FROM {records} WHERE run = v.id OFFSET 0) r`
	}
	recs, err := x.queryRows(q, args...)
	if err != nil {
		return err
	}
	defer recs.Close()
	for recs.Next() {
		var id journal.RunID
		var rev int64
		var data []byte
		var nums dbx.Numbers
		if err := recs.Scan(&id, nums.Into("rev", &rev), &data); err != nil {
			return err
		}
		a := x.ahead[id]
		if err := nums.Take(); err != nil {
			a.bad = &unreadableError{run: id, err: fmt.Errorf("a record: %w", err)}
			continue
		}
		a.recs[rev] = data
	}
	return recs.Err()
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

// keepRow keeps a row update for flushRows, and writes what is kept when that holds
// much: else a claim of runs with large inputs would hold every state twice.
func (x *sqlTx) keepRow(r rowVals, size int) error {
	r.size = size
	x.rowsLeft, x.sizeLeft = append(x.rowsLeft, r), x.sizeLeft+size
	if x.sizeLeft < maxBytesWritten {
		return nil
	}
	return x.flushRows()
}

// flushRows writes the row updates writeRow kept (sqlTx.together), a power of
// two of them to a statement, and to one no more than maxBytesWritten of state,
// but for a single row that has more.
func (x *sqlTx) flushRows() error {
	for len(x.rowsLeft) > 0 {
		fit, size := 0, 0
		for fit < min(len(x.rowsLeft), maxRowsWritten) && (fit == 0 || size+x.rowsLeft[fit].size <= maxBytesWritten) {
			size += x.rowsLeft[fit].size
			fit++
		}
		n := 1
		for 2*n <= fit {
			n *= 2
		}
		args := make([]any, 0, n*runRowCols)
		for _, r := range x.rowsLeft[:n] {
			args = append(args, r.vals...)
		}
		if _, err := x.exec(x.rowsLeft[0].updateMany(x.s.name(tblRuns), n), args...); err != nil {
			return fmt.Errorf("sqlstore: write %d runs: %w", n, err)
		}
		x.rowsLeft = x.rowsLeft[n:]
	}
	x.rowsLeft, x.sizeLeft = nil, 0
	return nil
}

const (
	// maxRowsWritten keeps a statement's arguments well under Postgres's 65,535.
	maxRowsWritten = 256
	// maxBytesWritten bounds what the driver copies for one statement.
	maxBytesWritten = 4 << 20
)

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
	rows := strings.TrimSuffix(strings.Repeat(row+", ", n), ", ")
	return "UPDATE " + table + " r SET " + strings.Join(sets, ", ") +
		" FROM (VALUES " + rows + ") v(" + strings.Join(r.names[:], ", ") + ") WHERE r.id = v." + r.names[key]
}
