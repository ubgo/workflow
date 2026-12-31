package sqlstore

import (
	"bytes"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"math"
	"slices"

	"github.com/ubgo/workflow/journal"
)

// peek reads a run and its records without a lock, in one statement, so they
// belong together; nil as lockRow. The rest of its row is not read: a write that
// changes the run does not go on.
func (x *sqlTx) peek(id journal.RunID) ([]byte, *rowMeta, map[int64]*journal.Stored, error) {
	const q = `SELECT -1, state, let_go FROM {runs} WHERE id = ? AND pruned = 0
	UNION ALL
	SELECT rev, data, NULL FROM {records} WHERE run = ?`
	rows, err := x.queryRows(q, string(id), string(id))
	if err != nil {
		return nil, nil, nil, err
	}
	defer rows.Close()
	var blob []byte
	m := &rowMeta{peeked: true, recs: map[int64][]byte{}}
	recs := map[int64]*journal.Stored{}
	for rows.Next() {
		var rev int64
		var data []byte
		var letGo sql.NullInt64
		if err := rows.Scan(&rev, &data, &letGo); err != nil {
			return nil, nil, nil, err
		}
		if rev < 0 {
			blob, m.letGo = data, letGo.Int64 == 1
			continue
		}
		if recs[rev], err = record(id, rev, data); err != nil {
			return nil, nil, nil, err
		}
		m.recs[rev] = data
	}
	if err := rows.Err(); err != nil || blob == nil {
		return nil, nil, nil, err
	}
	m.read = &rowRead{blob: blob, cols: m.runCols}
	return blob, m, recs, nil
}

// asOne is a write's answer err, unless the runs it read without a lock must be
// locked first: one it changed, or one another write changed since. Each was a
// read of its own, so together they are one moment only when all of them are
// still as they were read, in one statement at the end. That holds for a refusal
// too: it may rest on a mix no moment had.
func (x *sqlTx) asOne(err error) error {
	if len(x.locks.relock) > 0 {
		return &relockError{ids: x.locks.relock}
	}
	var ids []string
	for _, id := range x.order {
		if x.rows[id].peeked {
			ids = append(ids, string(id))
		}
	}
	for part := range slices.Chunk(ids, lockChunk) {
		if again := x.sameAsRead(part); again != nil {
			var re *relockError
			if err != nil && !errors.As(again, &re) {
				return err // the transaction is over: err says why
			}
			return again
		}
	}
	return err
}

// sameAsRead answers relockError with the peeked runs that are not as they were
// read. The database hashes them, so they do not travel a second time.
func (x *sqlTx) sameAsRead(ids []string) error {
	in := " IN (" + marks(len(ids)) + ")"
	q := "SELECT id, -1, sha256(state) FROM {runs} WHERE id" + in + ` AND pruned = 0
	UNION ALL
	SELECT run, rev, sha256(data) FROM {records} WHERE run` + in
	rows, err := x.queryRows(q, append(stringArgs(ids), stringArgs(ids)...)...)
	if err != nil {
		return err
	}
	defer rows.Close()
	same := map[journal.RunID]int{}
	for rows.Next() {
		var id journal.RunID
		var rev int64
		var now []byte
		if err := rows.Scan(&id, &rev, &now); err != nil {
			return err
		}
		m := x.rows[id]
		was, ok := m.read.blob, true
		if rev >= 0 {
			was, ok = m.recs[rev]
		}
		if sum := sha256.Sum256(was); ok && bytes.Equal(sum[:], now) {
			same[id]++
		} else {
			same[id] = math.MinInt
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	var moved []journal.RunID
	for _, id := range ids {
		if id := journal.RunID(id); same[id] != 1+len(x.rows[id].recs) {
			moved = append(moved, id)
		}
	}
	if len(moved) > 0 {
		return &relockError{moved: moved}
	}
	return nil
}

// unchanged reports whether a run read without a lock is as it was read.
func (m *rowMeta) unchanged(st *journal.RunState) (bool, error) {
	blob, recs, err := split(st)
	if err != nil || st.LetGo != m.letGo || !bytes.Equal(blob, m.read.blob) || len(recs) != len(m.recs) {
		return false, err
	}
	for rev, r := range recs {
		data, err := json.Marshal(r)
		if err != nil || !bytes.Equal(data, m.recs[rev]) {
			return false, err
		}
	}
	return true, nil
}
