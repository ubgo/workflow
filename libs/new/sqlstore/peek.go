package sqlstore

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"math"
	"slices"

	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/internal/dbx"
)

// How a write reads the runs below the one it changes. Locks go up the tree
// (lockorder.go), so a lock taken on the way down could close a circle, and most of
// those runs are only asked about.
//
//  1. The write says that it can run again: peekDown, before its first read. The app's
//     own transaction cannot, and neither can a write that forgets it: there each run
//     is locked as it is read. upTo names the parent it changes, so that the runs above
//     that one are read without a lock too.
//  2. Each run it reads leads to others: its children, and those of its old
//     generations (lockSet.follow, called by track).
//  3. Run reads such a run with peek: the state and the records in one statement, no
//     lock. One that was locked before the write began is read as any other.
//  4. The write's rules work on what was read. When they changed such a run, its save
//     notes it (lockSet.relock) and writes nothing of it.
//  5. At the end asOne asks the database for the hashes of all runs read so, in one
//     statement for each 500. Were some changed by this write, or since by another, the
//     answer rests on a mix that no moment had: it is a relockError with their ids.
//  6. again rolls the try back and begins a new one: lockFirst locks those runs, the
//     deepest first, and the write reads everything afresh. Each try names runs that
//     were not locked before, so it comes to an end.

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
		var letGo int64
		var nums dbx.Numbers
		if err := rows.Scan(nums.Into("rev", &rev), &data, nums.IntoOrNull("let_go", &letGo)); err != nil {
			return nil, nil, nil, err
		}
		if err := nums.Take(); err != nil {
			return nil, nil, nil, &unreadableError{run: id, err: err}
		}
		if rev < 0 {
			blob, m.letGo = data, letGo == 1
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
	var late *relockError
	if errors.As(err, &late) { // a pause lock it did not get: that one is taken first as well
		late.ids = append(late.ids, x.locks.relock...)
		return late
	}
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
