package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// A limit key's row (limitsTable) holds its cap and the count of slots
// held; a run's rows (runLimitsTable) name the keys it counts against and
// which of their slots it holds. Every change of a count is a statement
// under the key row's lock, taken in key order, in the transaction that
// changes the run (C4): admission, and every write that stops, parks,
// resets or resumes a run.

// SetLimit implements backend.Limiter. Runs waiting for a slot of the key
// are made due, so a raised cap admits them.
func (b *Backend) SetLimit(ctx context.Context, key string, l backend.Limit) error {
	if !l.Valid() {
		return fmt.Errorf("%w: limit %q: not a valid Limit", journal.ErrMisuse, key)
	}
	return b.s.inTx(ctx, func(_ context.Context, x *sqlTx) error {
		if _, err := x.lockLimit(key, limitCap{max: l}, false); err != nil {
			return err
		}
		x.wake[hashKey(key)] = true
		return nil
	})
}

// limitRow is one limit key's row as locked.
type limitRow struct {
	hash string
	max  backend.Limit
	held int

	recapped bool // this write changed the cap
}

// room reports whether the key admits one more run beside outside
// holders.
func (r limitRow) room(outside int) bool {
	n, capped := r.max.N()
	return !capped || r.held+outside < n
}

// limitCap is the cap a write brings to a key: stored by a person or a
// MaxOf (SetLimit, an answer) when byCode is false, else a LimitBy maximum,
// which never replaces a stored one.
type limitCap struct {
	max    backend.Limit
	byCode bool
}

// lockLimit locks a key's row and writes c as its cap, unless c is a LimitBy
// maximum and the cap was stored by a person or a MaxOf. A key with no row
// gets one with c. With keep, a row that is there keeps its cap whatever c is:
// a start is judged by it and changes nothing.
func (x *sqlTx) lockLimit(key string, c limitCap, keep bool) (limitRow, error) {
	s := x.s
	r := limitRow{hash: hashKey(key)}
	var (
		maxRuns, none, code int64
		err                 error
	)
	n, capped := c.max.N()
	q := s.sql("SELECT max_runs, no_limit, by_code, held FROM " + s.name(tblLimits) + " WHERE key_hash = ?" + s.forUpdate())
	for {
		err = x.tx.QueryRowContext(x.ctx, q, r.hash).Scan(&maxRuns, &none, &code, &r.held)
		if err == nil {
			break
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return r, err
		}
		// A key's first row. Two first admissions may both find none: the
		// insert that loses the race writes nothing, and the loop locks the
		// winner's row once its transaction ends.
		res, err := x.tx.ExecContext(x.ctx, s.sql("INSERT INTO "+s.name(tblLimits)+" (key_hash, lkey, max_runs, no_limit, by_code, held, rewake) VALUES (?, ?, ?, ?, ?, 0, 0) ON CONFLICT (key_hash) DO NOTHING"),
			r.hash, key, n, boolInt(!capped), boolInt(c.byCode))
		if err != nil {
			return r, err
		}
		if made, err := res.RowsAffected(); err != nil || made == 1 {
			r.max = c.max
			return r, err
		}
	}
	r.max = backend.MaxRuns(int(maxRuns))
	if none == 1 {
		r.max = backend.NoLimit
	}
	if keep || c.byCode && code == 0 || c.max == r.max && c.byCode == (code == 1) {
		return r, nil
	}
	if c.max != r.max { // a changed cap may admit waiting runs
		r.max, r.recapped = c.max, true
		x.wake[r.hash] = true
	}
	_, err = x.tx.ExecContext(x.ctx, s.sql("UPDATE "+s.name(tblLimits)+" SET max_runs = ?, no_limit = ?, by_code = ? WHERE key_hash = ?"),
		n, boolInt(!capped), boolInt(c.byCode), r.hash)
	return r, err
}

// nameLimits records the limit keys a new run names, holding none yet.
func (x *sqlTx) nameLimits(run journal.RunID, keys []journal.LimitKey) error {
	if len(keys) == 0 {
		return nil
	}
	x.rows[run].named = true
	s := x.s
	last := map[string]journal.LimitKey{} // a key named twice is one, declared as the last of them (rename)
	for _, k := range keys {
		last[k.Key] = k
	}
	for _, name := range slices.Sorted(maps.Keys(last)) {
		k := last[name]
		_, err := x.tx.ExecContext(x.ctx, s.sql("INSERT INTO "+s.name(tblRunLimits)+" (run, key_hash, lkey, max_runs, release_waiting, held, live) VALUES (?, ?, ?, ?, ?, 0, 1)"),
			string(run), hashKey(k.Key), k.Key, k.Max, boolInt(k.ReleaseWhileWaiting))
		if err != nil {
			return err
		}
	}
	return nil
}

// runLimit is one row of runLimitsTable.
type runLimit struct {
	key  journal.LimitKey
	hash string
	held bool
}

// runLimits reads the keys a run names, by key hash.
func (x *sqlTx) runLimits(run journal.RunID) (map[string]*runLimit, error) {
	s := x.s
	if !x.rows[run].named {
		return map[string]*runLimit{}, nil
	}
	rows, err := x.tx.QueryContext(x.ctx, s.sql("SELECT key_hash, lkey, max_runs, release_waiting, held FROM "+s.name(tblRunLimits)+" WHERE run = ?"), string(run))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]*runLimit{}
	for rows.Next() {
		var (
			l         runLimit
			rel, held int64
		)
		if err := rows.Scan(&l.hash, &l.key.Key, &l.key.Max, &rel, &held); err != nil {
			return nil, err
		}
		l.key.ReleaseWhileWaiting, l.held = rel == 1, held == 1
		out[l.hash] = &l
	}
	return out, rows.Err()
}

// releaseSlots gives back a run's slots: every one, or with parked only those
// whose limit lets go while the run waits. The runs waiting for a slot of
// those keys are made due when the transaction saves. A run that gives back
// every slot starts over at its next admission, so it waits for no key either.
func (x *sqlTx) releaseSlots(run journal.RunID, parked bool) error {
	m := x.rows[run]
	if m == nil {
		return nil
	}
	if !parked {
		m.unblock()
	}
	if m.holds == 0 {
		return nil
	}
	s := x.s
	q := "SELECT key_hash FROM " + s.name(tblRunLimits) + " WHERE run = ? AND held = 1"
	if parked {
		q += " AND release_waiting = 1"
	}
	hashes, err := x.strings(q+" ORDER BY key_hash", string(run))
	if err != nil {
		return err
	}
	for _, h := range hashes {
		if err := x.dropSlot(run, h); err != nil {
			return err
		}
		x.given[h]++ // the save lowers the count (takeCount), so the key's lock is held for less long; nothing reads it before: an admission gives back at once
		m.holds--
	}
	return nil
}

// giveBack returns one slot a run holds, now.
func (x *sqlTx) giveBack(run journal.RunID, hash string) error {
	if _, err := x.tx.ExecContext(x.ctx, x.s.sql("UPDATE "+x.s.name(tblLimits)+" SET held = held - 1 WHERE key_hash = ? AND held > 0"), hash); err != nil {
		return err
	}
	return x.dropSlot(run, hash)
}

// dropSlot is giveBack without the key's count.
func (x *sqlTx) dropSlot(run journal.RunID, hash string) error {
	x.freed(hash)
	_, err := x.tx.ExecContext(x.ctx, x.s.sql("UPDATE "+x.s.name(tblRunLimits)+" SET held = 0 WHERE run = ? AND key_hash = ?"), string(run), hash)
	return err
}

// freed notes that a key may have a slot for one more waiter than before, and
// for no fewer: the waiters offered a slot already keep theirs.
func (x *sqlTx) freed(hash string) {
	if !x.wake[hash] {
		x.wake[hash] = false
	}
}

// holdingSQL counts the runs that hold a key's slot or are queued or
// running under it; the live index keeps the key's ended runs out of the
// scan.
func holdingSQL(s *Store) string {
	return "SELECT COUNT(*) FROM " + s.name(tblRunLimits) + " l JOIN " + s.name(tblRuns) + " r ON r.id = l.run" +
		" WHERE l.key_hash = ? AND l.live = 1 AND r.status NOT IN ('done', 'cancelled', 'failed', 'changed') AND (l.held = 1 OR r.status IN ('queued', 'running'))"
}

// Holding implements backend.Limiter: the runs that name the key and are
// queued, running, or waiting with its slot, for SkipWhenFull.
func (b *Backend) Holding(ctx context.Context, key string) (int, backend.Limit, error) {
	s := b.s
	h := hashKey(key)
	var n int
	if err := s.single(ctx, laneWork, func(ctx context.Context, q pooled) error {
		return q.QueryRowContext(ctx, s.sql(holdingSQL(s)), h).Scan(&n)
	}); err != nil {
		return 0, backend.Limit{}, err
	}
	var maxRuns, none int64
	err := s.single(ctx, laneWork, func(ctx context.Context, q pooled) error {
		return q.QueryRowContext(ctx, s.sql("SELECT max_runs, no_limit FROM "+s.name(tblLimits)+" WHERE key_hash = ?"), h).Scan(&maxRuns, &none)
	})
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return n, backend.Limit{}, nil // no cap stored yet: the engine judges by the LimitBy maximum
	case err == nil && none == 1:
		return n, backend.NoLimit, nil
	case err != nil:
		return 0, backend.Limit{}, err
	}
	return n, backend.MaxRuns(int(maxRuns)), nil
}

// Holders implements backend.Limiter. The slots held are read from the key's part
// of the index, so the runs that wait for the key cost nothing.
func (b *Backend) Holders(ctx context.Context, key string, n int) (out []backend.RunRow, total int, err error) {
	s := b.s
	held := " FROM " + s.name(tblRunLimits) + " l WHERE l.key_hash = ? AND l.live = 1 AND l.held = 1"
	h := hashKey(key)
	err = s.read(ctx, laneWork, func(_ context.Context, x *sqlTx) error {
		if err := x.tx.QueryRowContext(x.ctx, s.sql("SELECT COUNT(*)"+held), h).Scan(&total); err != nil || total == 0 || n < 1 {
			return err
		}
		out, err = x.runRows("r.id IN (SELECT l.run"+held+") ORDER BY r.id LIMIT ?", h, n)
		return err
	})
	return out, total, err
}

// Waiters implements backend.Limiter: the keys in the order of their hashes. Each
// key is one probe of the waiters' index per group of runs one worker can claim
// alike (wakeBlocked), however many runs wait.
func (b *Backend) Waiters(ctx context.Context, after string, n int) (out []backend.RunRow, err error) {
	s := b.s
	last := ""
	if after != "" {
		last = hashKey(after)
	}
	next := s.sql("SELECT blocked FROM " + s.name(tblRuns) + " WHERE blocked > ? ORDER BY blocked LIMIT 1")
	err = s.read(ctx, laneWork, func(_ context.Context, x *sqlTx) error {
		for len(out) < n {
			keys, err := x.strings(next, last)
			if err != nil || len(keys) == 0 {
				return err
			}
			last = keys[0]
			first, err := x.firstWaiter(last)
			if err != nil {
				return err
			}
			out = append(out, first...)
		}
		return nil
	})
	return out, err
}

// firstWaiter is the first of the runs that wait for the key, in the claim's
// order; none when a cancel already keeps every one from a claim.
func (x *sqlTx) firstWaiter(hash string) (first []backend.RunRow, err error) {
	var best candidate
	for _, paused := range []int{0, 1} {
		parts, err := x.distinct("part", "blocked = ? AND paused = ?", []any{hash, paused})
		if err != nil {
			return nil, err
		}
		for _, part := range parts {
			rows, err := x.tx.QueryContext(x.ctx, x.s.sql("SELECT rank, wake_at, id FROM "+x.s.name(tblRuns)+
				" WHERE blocked = ? AND paused = ? AND part = ? AND wake_at IS NOT NULL ORDER BY rank, wake_at, id LIMIT 1"), hash, paused, part)
			if err != nil {
				return nil, err
			}
			for rows.Next() {
				var c candidate
				if err := rows.Scan(&c.rank, &c.at, &c.id); err != nil {
					_ = rows.Close()
					return nil, err
				}
				if best.id == "" || c.compare(best) < 0 {
					best = c
				}
			}
			if err := errors.Join(rows.Err(), rows.Close()); err != nil {
				return nil, err
			}
		}
	}
	if best.id == "" {
		return nil, nil
	}
	return x.runRows("r.id = ?", best.id)
}

// runRows reads the rows of the runs that match, without a lock.
func (x *sqlTx) runRows(cond string, args ...any) ([]backend.RunRow, error) {
	rows, err := x.tx.QueryContext(x.ctx, x.s.sql("SELECT "+x.s.rowCols()+" FROM "+x.s.name(tblRuns)+" r WHERE "+cond), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []backend.RunRow
	for rows.Next() {
		r, err := scanRow(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}
