package sqlstore

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/ubgo/workflow/journal"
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
	if x.peeks && x.below[id] && !x.locked[id] {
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
		x.held, m = append(x.held, id), meta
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
	m.pin, m.generation = st.Pin, st.Generation
	x.track(id, st, m)
	return st, nil
}

// Create implements journal.Tx.
func (x *sqlTx) Create(st *journal.RunState) error {
	if x.readOnly {
		return fmt.Errorf("%w: a read creates no run", ErrInvalid)
	}
	if x.runs[st.Run] != nil {
		return fmt.Errorf("sqlstore: run %s created twice", st.Run)
	}
	x.track(st.Run, st, &rowMeta{created: true, recs: map[int64][]byte{}})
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
		return a.blob, a.meta, nil
	}
	blob, m, err := scanLocked(x.tx.QueryRowContext(x.ctx, x.s.sql("SELECT "+lockCols+" FROM "+x.s.name(tblRuns)+" WHERE id = ?"+x.forUpdate()), string(id)).Scan)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil, nil
	}
	return blob, m, err
}

// lockCols are the columns scanLocked reads, in its order.
const lockCols = "state, keep_key, library, queue, rank, paused, blocked, woken, made_by, recheck_at, outside, lease_until, holder, holds, named, source, tick, pruned, status, dead_at, let_go, claim_at"

// scanLocked reads a run's row, the columns named before lockCols into first;
// nil when the run was pruned.
func scanLocked(scan func(...any) error, first ...any) ([]byte, *rowMeta, error) {
	var (
		blob                         []byte
		m                            rowMeta
		keep, lib, paused, named, pr int64
		blocked, woken, madeBy       sql.NullString
		holder, source               sql.NullString
		recheck, dead, letGo, claim  sql.NullInt64
		status                       string
	)
	err := scan(append(first, &blob, &keep, &lib, &m.queue, &m.priority, &paused, &blocked, &woken, &madeBy, &recheck, &m.outside, &m.leaseUntil,
		&holder, &m.holds, &named, &source, &m.tick, &pr, &status, &dead, &letGo, &claim)...)
	if err != nil || pr == 1 {
		return nil, nil, err
	}
	m.priority = -m.priority
	m.ended = journal.RunStatus(status).Stopped()
	m.keepKey, m.library, m.paused, m.named = keep == 1, lib == 1, paused == 1, named != 0
	m.stale = named == namedStale
	m.blocked, m.holder, m.source, m.recheck = blocked.String, holder.String, source.String, recheck.Int64
	m.deadAt, m.letGo = dead.Int64, letGo.Int64 == 1
	m.wasBlocked, m.woken, m.madeBy, m.claimAt = m.blocked, woken.String, madeBy.String, claim.Int64
	m.read = &rowRead{blob: blob, meta: m}
	return blob, &m, nil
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
	rows, err := x.tx.QueryContext(x.ctx, x.s.sql("SELECT rev, data FROM "+x.s.name(tblRecords)+" WHERE run = ?"), string(id))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var rev int64
		var data []byte
		if err := rows.Scan(&rev, &data); err != nil {
			return nil, err
		}
		if err := add(rev, data); err != nil {
			return nil, err
		}
	}
	return out, rows.Err()
}

func (x *sqlTx) track(id journal.RunID, st *journal.RunState, m *rowMeta) {
	x.runs[id], x.rows[id] = st, m
	x.order = append(x.order, id)
	if !x.peeks {
		return
	}
	if st.Parent != nil && (x.top[id] || x.below[id]) {
		x.below[st.Parent.Run] = true
	}
	for _, l := range st.Children {
		x.below[l.Run] = true
	}
	for _, p := range st.Past {
		for _, l := range p.Children {
			x.below[l.Run] = true
		}
	}
}
