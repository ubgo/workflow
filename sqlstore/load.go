package sqlstore

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/internal/dbx"
)

// Run implements journal.Tx: the run, its row locked until the
// transaction ends. A pruned run is gone.
func (x *sqlTx) Run(id journal.RunID) (*journal.RunState, error) {
	if st := x.runs[id]; st != nil {
		return st, nil
	}
	if x.skip[id] || x.start != nil && x.start.run == id && x.start.free {
		return nil, nil
	}
	var st *journal.RunState
	var m *rowMeta
	if x.locks.unlocked(id) {
		blob, meta, recs, err := x.peek(id)
		if err != nil || meta == nil {
			return nil, err
		}
		if st, err = join(blob, recs); err != nil {
			return nil, &unreadableError{run: id, err: err}
		}
		m = meta
	} else {
		blob, meta, err := x.lockRow(id)
		if err != nil || meta == nil {
			return nil, err
		}
		x.locks.held, m = append(x.locks.held, id), meta
		c := x.ahead[id].decoded()
		if c == nil {
			if c, err = decode(blob); err != nil {
				return nil, &unreadableError{run: id, err: err}
			}
		}
		recs, err := x.loadRecords(id, m, c.saved())
		if err != nil {
			return nil, err
		}
		if st, err = c.join(recs); err != nil {
			return nil, &unreadableError{run: id, err: err}
		}
		delete(x.ahead, id) // read, and maybe large
	}
	st.LetGo = m.letGo
	m.pin, m.generation, m.token = st.Pin, st.Generation, st.Token
	x.track(id, st, m)
	return st, nil
}

var _ journal.LiveTx = (*sqlTx)(nil)

// Live implements journal.LiveTx: those of ids that have not ended, asked for in
// parts, so a parent of very many ended children reads none of them. It takes no
// lock; the interface says why none is needed.
func (x *sqlTx) Live(ids []journal.RunID) (live []journal.RunID, err error) {
	var ask []journal.RunID
	for _, id := range ids {
		if st := x.runs[id]; st == nil && !x.skip[id] {
			ask = append(ask, id)
		} else if st != nil && !st.Status.Ended() { // as this write has it
			live = append(live, id)
		}
	}
	err = inChunks(ask, func(in string, args []any) error {
		got, err := x.strings("SELECT id FROM {runs} WHERE id IN ("+in+") AND status NOT IN "+endedStatuses+" AND pruned = 0", args...)
		live = append(live, runIDs(got)...)
		return err
	})
	return live, err
}

var _ journal.ClockTx = (*sqlTx)(nil)

// Now implements journal.ClockTx: the time of this transaction, by which refunds are timed too.
func (x *sqlTx) Now() (time.Time, error) { return x.now() }

var _ journal.PrunedTx = (*sqlTx)(nil)

// Pruned implements journal.PrunedTx, from the row that stays of a run with a kept key.
func (x *sqlTx) Pruned(id journal.RunID) (*journal.PrunedChild, error) {
	var status string
	err := x.queryRow("SELECT status FROM {runs} WHERE id = ? AND pruned = 1", string(id)).Scan(&status)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &journal.PrunedChild{Run: id, Status: journal.RunStatus(status)}, nil
}

// Create implements journal.Tx. A child's key is the library's own, so its row stays,
// pruned, as long as the run that made it; fill says more of a run that an engine makes.
func (x *sqlTx) Create(st *journal.RunState) error {
	if x.readOnly {
		return fmt.Errorf("%w: a read creates no run", ErrInvalid)
	}
	if x.runs[st.Run] != nil {
		return fmt.Errorf("sqlstore: run %s created twice", st.Run)
	}
	m := &rowMeta{created: true, recs: map[int64][]byte{}}
	if st.Parent != nil {
		m.library, m.madeBy = true, string(st.Parent.Run)
	}
	x.track(st.Run, st, m)
	return nil
}

func record(id journal.RunID, rev int64, data []byte) (*journal.Stored, error) {
	s := &journal.Stored{}
	if err := json.Unmarshal(data, s); err != nil {
		return nil, &unreadableError{run: id, err: fmt.Errorf("record rev %d: %w", rev, err)}
	}
	return s, nil
}

// lockRow reads and locks a run's row; nil when there is none or it was
// pruned.
func (x *sqlTx) lockRow(id journal.RunID) ([]byte, *rowMeta, error) {
	if a := x.ahead[id]; a != nil {
		if a.bad != nil {
			return nil, nil, a.bad
		}
		return a.blob, a.meta, nil
	}
	_, blob, m, err := scanLocked(x.queryRow("SELECT "+lockCols+" FROM {runs} WHERE id = ?"+x.forUpdate(), string(id)))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil, nil
	}
	return blob, m, err
}

// lockCols are the columns scanLocked reads, in its order.
const lockCols = `id, state, keep_key, library, queue, rank, paused, blocked, woken, made_by, recheck_at,
	outside, lease_until, holder, holds, named, source, tick, pruned, status, dead_at, let_go, claim_at`

// scanLocked reads a run's row; a nil meta when the run was pruned, an unreadableError when
// a number column of it holds none.
func scanLocked(sc scanner) (id journal.RunID, blob []byte, meta *rowMeta, err error) {
	var (
		m                            rowMeta
		nums                         dbx.Numbers
		keep, lib, paused, named, pr int64
		blocked, woken, madeBy       sql.NullString
		holder, source               sql.NullString
		dead, letGo                  int64
		status                       string
	)
	err = sc.Scan((*string)(&id), &blob, nums.Into("keep_key", &keep), nums.Into("library", &lib), &m.queue, nums.Into("rank", &m.priority),
		nums.Into("paused", &paused), &blocked, &woken, &madeBy, nums.IntoOrNull("recheck_at", &m.recheck),
		nums.Into("outside", &m.outside), nums.Into("lease_until", &m.leaseUntil), &holder, nums.Into("holds", &m.holds),
		nums.Into("named", &named), &source, nums.Into("tick", &m.tick), nums.Into("pruned", &pr), &status,
		nums.IntoOrNull("dead_at", &dead), nums.IntoOrNull("let_go", &letGo), nums.IntoOrNull("claim_at", &m.claimAt))
	if err != nil || pr == 1 {
		return id, nil, nil, err
	}
	if err := nums.Take(); err != nil {
		return id, nil, nil, &unreadableError{run: id, err: err}
	}
	m.priority = -m.priority
	m.ended = journal.RunStatus(status).Stopped()
	m.keepKey, m.library, m.paused, m.named = keep == 1, lib == 1, paused == 1, named != 0
	m.stale = named == namedStale
	m.blocked, m.holder, m.source = blocked.String, holder.String, source.String
	m.deadAt, m.letGo = dead, letGo == 1
	m.wasBlocked, m.woken, m.madeBy = m.blocked, woken.String, madeBy.String
	m.read = &rowRead{blob: blob, cols: m.runCols}
	return id, blob, &m, nil
}

// loadRecords reads every record row of a run, none of one that saved none.
func (x *sqlTx) loadRecords(id journal.RunID, m *rowMeta, saved bool) (map[int64]*journal.Stored, error) {
	m.recs = map[int64][]byte{}
	out := map[int64]*journal.Stored{}
	if !saved {
		return out, nil
	}
	add := func(rev int64, data []byte) (err error) {
		m.recs[rev] = data
		out[rev], err = record(id, rev, data)
		return err
	}
	if a := x.ahead[id]; a != nil {
		for rev, data := range a.recs {
			if err := add(rev, data); err != nil {
				return nil, err
			}
		}
		return out, nil
	}
	rows, err := x.queryRows("SELECT rev, data FROM {records} WHERE run = ?", string(id))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var rev int64
		var data []byte
		if err := scanRev(rows, id, &rev, &data); err != nil {
			return nil, err
		}
		if err := add(rev, data); err != nil {
			return nil, err
		}
	}
	return out, rows.Err()
}

// scanRev reads the rev of a record of run, and the columns after it into rest; an
// unreadableError when rev holds no number.
func scanRev(sc scanner, run journal.RunID, rev *int64, rest ...any) error {
	var nums dbx.Numbers
	if err := sc.Scan(append([]any{nums.Into("rev", rev)}, rest...)...); err != nil {
		return err
	}
	if err := nums.Take(); err != nil {
		return &unreadableError{run: run, err: fmt.Errorf("a record: %w", err)}
	}
	return nil
}

func (x *sqlTx) track(id journal.RunID, st *journal.RunState, m *rowMeta) {
	x.runs[id], x.rows[id] = st, m
	x.order = append(x.order, id)
	x.locks.follow(id, st)
}

// forget lets go of a run that was read, so no save writes it. Its row stays locked.
func (x *sqlTx) forget(id journal.RunID) {
	delete(x.runs, id)
	delete(x.rows, id)
	x.order = slices.DeleteFunc(x.order, func(o journal.RunID) bool { return o == id })
}
