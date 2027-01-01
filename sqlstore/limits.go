package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"slices"

	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/internal/dbx"
)

// A limit key's row (limitsTable) holds its cap and the count of slots held; a
// run's rows (runLimitsTable) name the keys it counts against and which of their
// slots it holds. A count changes under the lock of the key's row, in the write
// that changes the run: its admission (admit.go), and every write that stops,
// parks, resets or resumes it. A write locks its keys in the order of their hashes.

// SetLimit implements backend.Limiter. A raised cap is offered to the runs that wait
// for the key in the same write. A limit that is not valid is ErrMisuse.
func (b *Backend) SetLimit(ctx context.Context, key string, l backend.Limit) error {
	if !l.Valid() {
		return fmt.Errorf("%w: limit %q: not a valid Limit", journal.ErrMisuse, key)
	}
	return b.s.inTx(ctx, func(x *sqlTx) error {
		if _, err := x.lockLimit(key, limitCap{max: l, from: capByPerson}); err != nil {
			return err
		}
		x.limits.changed(hashKey(key))
		return nil
	})
}

// limitRow is one limit key's row, which the transaction has locked.
type limitRow struct {
	limitCap
	hash string
	held int

	recapped bool // this write changed the cap
}

// room reports whether the key admits one more run beside outside holders.
func (r limitRow) room(outside int) bool {
	n, capped := r.max.N()
	return !capped || r.held+outside < n
}

// limitCap is the cap of a key, and who chose it.
type limitCap struct {
	max  backend.Limit
	from capFrom
}

// codeCap is the cap that a run brings with it: the LimitBy maximum of its key.
func codeCap(k journal.LimitKey) limitCap {
	return limitCap{max: backend.MaxRuns(k.Max), from: capByCode}
}

// capFrom is who chose a cap. It is saved (by_code).
type capFrom int64

const (
	capByPerson capFrom = 0 // SetLimit: it stays until the next SetLimit or MaxOf answer
	capByCode   capFrom = 1 // LimitBy: the next admission or start with SkipWhenFull replaces it
	capByMaxOf  capFrom = 2 // it stays like one of SetLimit, but each admission asks again
)

// lockLimit locks a key's row and writes c as its cap, unless c is a LimitBy
// maximum and the cap was stored by a person or a MaxOf.
func (x *sqlTx) lockLimit(key string, c limitCap) (limitRow, error) {
	r, err := x.lockLimitKeepingCap(key, c)
	if err != nil {
		return r, err
	}
	return x.recap(r, c)
}

// recap is lockLimit for a row that the transaction has locked.
func (x *sqlTx) recap(r limitRow, c limitCap) (limitRow, error) {
	if c.from == capByCode && r.from != capByCode || c == r.limitCap {
		return r, nil
	}
	if c.max != r.max { // a changed cap may admit waiting runs
		r.recapped = true
		x.limits.changed(r.hash)
	}
	r.limitCap = c
	n, capped := c.max.N()
	_, err := x.exec("UPDATE {limits} SET max_runs = ?, no_limit = ?, by_code = ? WHERE key_hash = ?",
		n, boolInt(!capped), int64(c.from), r.hash)
	return r, err
}

// lockLimitKeepingCap locks a key's row and leaves its cap as it is. A key without a
// row gets one with c.
func (x *sqlTx) lockLimitKeepingCap(key string, c limitCap) (limitRow, error) {
	r := limitRow{hash: hashKey(key)}
	n, capped := c.max.N()
	q := "SELECT max_runs, no_limit, by_code, held FROM {limits} WHERE key_hash = ?" + x.forUpdate()
	for {
		var (
			maxRuns, none, from, held int64
			nums                      dbx.Numbers
		)
		err := x.queryRow(q, r.hash).Scan(
			nums.Into("max_runs", &maxRuns), nums.Into("no_limit", &none), nums.Into("by_code", &from), nums.Into("held", &held))
		if err == nil {
			if err := nums.Take(); err != nil {
				return r, unreadLimit(key, err)
			}
			r.held = int(held)
			r.limitCap = limitCap{max: backend.MaxRuns(int(maxRuns)), from: capFrom(from)}
			if none == 1 {
				r.max = backend.NoLimit
			}
			return r, nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return r, err
		}
		// A key's first row. Two first admissions may both find none: the
		// insert that loses the race writes nothing, and the loop locks the
		// winner's row once its transaction ends.
		made, err := x.exec(`INSERT INTO {limits} (key_hash, lkey, max_runs, no_limit, by_code, held, rewake)
	VALUES (?, ?, ?, ?, ?, 0, 0)
	ON CONFLICT (key_hash) DO NOTHING`, r.hash, key, n, boolInt(!capped), int64(c.from))
		if err != nil {
			return r, err
		}
		if made == 1 {
			r.limitCap = c
			return r, nil
		}
	}
}

// unreadLimit is the error of a call that needs the row of a limit key, a number column of
// which holds none.
func unreadLimit(key string, err error) error {
	return fmt.Errorf("sqlstore: the row of limit %q cannot be read: %w", key, err)
}

// nameLimits records the limit keys a new run names, holding none yet.
func (x *sqlTx) nameLimits(run journal.RunID, keys []journal.LimitKey) error {
	if len(keys) == 0 {
		return nil
	}
	x.rows[run].named = true
	last := map[string]journal.LimitKey{} // a key named twice is one, declared as the last of them (rename)
	for _, k := range keys {
		last[k.Key] = k
	}
	for _, name := range slices.Sorted(maps.Keys(last)) {
		k := last[name]
		_, err := x.exec(`INSERT INTO {run_limits} (run, key_hash, lkey, max_runs, release_waiting, held, live)
	VALUES (?, ?, ?, ?, ?, 0, 1)`, string(run), hashKey(k.Key), k.Key, k.Max, boolInt(k.ReleaseWhileWaiting))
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
	if !x.rows[run].named {
		return map[string]*runLimit{}, nil
	}
	const q = "SELECT key_hash, lkey, max_runs, release_waiting, held FROM {run_limits} WHERE run = ?"
	all, err := queryAll(x, func(sc scanner) (*runLimit, error) {
		l := &runLimit{}
		var (
			most, rel, held int64
			nums            dbx.Numbers
		)
		err := sc.Scan(&l.hash, &l.key.Key, nums.Into("max_runs", &most), nums.Into("release_waiting", &rel), nums.Into("held", &held))
		if err != nil {
			return nil, err
		}
		if err := nums.Take(); err != nil {
			return nil, &unreadableError{run: run, err: fmt.Errorf("a limit key: %w", err)}
		}
		l.key.Max, l.key.ReleaseWhileWaiting, l.held = int(most), rel == 1, held == 1
		return l, nil
	}, q, string(run))
	if err != nil {
		return nil, err
	}
	out := make(map[string]*runLimit, len(all))
	for _, l := range all {
		out[l.hash] = l
	}
	return out, nil
}

// releaseAll gives back every slot of a run. The runs waiting for one are offered
// it when the transaction saves. The run starts over at its next admission, so it
// waits for no key either.
func (x *sqlTx) releaseAll(run journal.RunID) error {
	m := x.rows[run]
	if m == nil {
		return nil
	}
	m.unblock()
	return x.release(run, m, "")
}

// releaseWaiting is releaseAll for a run that parks: it gives back the slots whose
// limit lets go while the run waits, and keeps the others.
func (x *sqlTx) releaseWaiting(run journal.RunID) error {
	m := x.rows[run]
	if m == nil {
		return nil
	}
	return x.release(run, m, " AND release_waiting = 1")
}

// release gives back the slots a run holds whose rows also match cond. The save
// lowers the counts of their keys (takeCount), so each key is locked for less
// long. Nothing reads a count before that: an admission gives back at once
// (giveBack).
func (x *sqlTx) release(run journal.RunID, m *rowMeta, cond string) error {
	if m.holds == 0 {
		return nil
	}
	q := "SELECT key_hash FROM {run_limits} WHERE run = ? AND held = 1" + cond + " ORDER BY key_hash"
	hashes, err := x.strings(q, string(run))
	if err != nil {
		return err
	}
	if missing := m.holds - int64(len(hashes)); cond == "" && missing > 0 {
		// A row of it holds no number, which SQLite allows. Without this its slot would be
		// taken for good, from the other runs of the key.
		const q = "SELECT key_hash FROM {run_limits} WHERE run = ? AND held + 0 <> held ORDER BY key_hash LIMIT ?"
		more, err := x.strings(q, string(run), missing)
		if err != nil {
			return err
		}
		hashes = append(hashes, more...)
	}
	for _, h := range hashes {
		if err := x.dropSlot(run, h); err != nil {
			return err
		}
		x.limits.gaveBack(h)
		m.holds--
	}
	return nil
}

// giveBack returns one slot a run holds, and lowers the key's count now. One that holds no
// number stays as it is, as in takeCount, which logs it.
func (x *sqlTx) giveBack(run journal.RunID, hash string) error {
	if _, err := x.exec("UPDATE {limits} SET held = held - 1 WHERE key_hash = ? AND held > 0 AND held + 0 = held", hash); err != nil {
		return err
	}
	return x.dropSlot(run, hash)
}

// dropSlot is giveBack without the key's count, which the save lowers.
func (x *sqlTx) dropSlot(run journal.RunID, hash string) error {
	x.limits.freed(hash)
	_, err := x.exec("UPDATE {run_limits} SET held = 0 WHERE run = ? AND key_hash = ?", string(run), hash)
	return err
}

// holdingSQL counts the runs that hold a key's slot, or are queued or running and
// name it. The live column keeps the ended runs of the key out of the read.
const holdingSQL = `SELECT COUNT(*)
	FROM {run_limits} l
	JOIN {runs} r ON r.id = l.run
	WHERE l.key_hash = ? AND l.live = 1 AND r.status NOT IN ` + stoppedStatuses + `
		AND (l.held = 1 OR r.status IN ` + activeStatuses + `)`

// Holding implements backend.Limiter: the runs that name the key and are
// queued, running, or waiting with its slot, for SkipWhenFull.
func (b *Backend) Holding(ctx context.Context, key string) (int, backend.Limit, error) {
	s := b.s
	h := hashKey(key)
	var n int
	if err := s.single(ctx, laneWork, func(ctx context.Context, q dbx.Conn) error {
		return q.QueryRowContext(ctx, s.sql(holdingSQL), h).Scan(&n)
	}); err != nil {
		return 0, backend.Limit{}, err
	}
	var (
		maxRuns, none int64
		nums          dbx.Numbers
	)
	err := s.single(ctx, laneWork, func(ctx context.Context, q dbx.Conn) error {
		row := q.QueryRowContext(ctx, s.sql("SELECT max_runs, no_limit FROM {limits} WHERE key_hash = ?"), h)
		return row.Scan(nums.Into("max_runs", &maxRuns), nums.Into("no_limit", &none))
	})
	if bad := nums.Take(); err == nil && bad != nil {
		err = unreadLimit(key, bad)
	}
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

// Holders implements backend.Limiter. The slots held are read from a part of the
// index of their own, so the runs that wait for the key cost nothing. One that cannot
// be read is counted, and logged in place of its row.
func (b *Backend) Holders(ctx context.Context, key string, n int) (out []backend.RunRow, total int, err error) {
	s := b.s
	n = backend.UpTo(n)
	const held = " FROM {run_limits} l WHERE l.key_hash = ? AND l.live = 1 AND l.held = 1"
	h := hashKey(key)
	err = s.read(ctx, laneWork, func(x *sqlTx) error {
		if err := x.queryRow("SELECT COUNT(*)"+held, h).Scan(&total); err != nil || total == 0 || n == 0 {
			return err
		}
		out, err = x.limitRuns(key, "r.id IN (SELECT l.run"+held+") ORDER BY r.id LIMIT ?", h, n)
		return err
	})
	return out, total, err
}

// Waiters implements backend.Limiter: the keys in the order of their hashes, with
// the first run that waits for each. A key costs one probe of the waiters' index
// for each of its parts, however many runs wait. A key whose first run cannot be read
// is left out, and that run is logged.
func (b *Backend) Waiters(ctx context.Context, after string, n int) (out []backend.RunRow, err error) {
	s := b.s
	n = backend.UpTo(n)
	last := ""
	if after != "" {
		last = hashKey(after)
	}
	const next = "SELECT blocked FROM {runs} WHERE blocked > ? ORDER BY blocked LIMIT 1"
	err = s.read(ctx, laneWork, func(x *sqlTx) error {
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

// firstWaiter is the first of the runs that wait for the key, paused or not, in the
// claim's order; none when a cancel already keeps every one from a claim.
func (x *sqlTx) firstWaiter(hash string) (first []backend.RunRow, err error) {
	const q = `SELECT rank, wake_at, id FROM {runs}
	WHERE blocked = ? AND paused = ? AND part = ? AND wake_at IS NOT NULL
	ORDER BY rank, wake_at, id
	LIMIT 1`
	var best candidate
	for _, paused := range []int{0, 1} {
		parts, err := x.distinct("part", "blocked = ? AND paused = ?", []any{hash, paused})
		if err != nil {
			return nil, err
		}
		for _, part := range parts {
			firsts, err := queryAll(x, func(sc scanner) (c candidate, err error) {
				var nums dbx.Numbers
				err = sc.Scan(nums.Into("rank", &c.rank), nums.Into("wake_at", &c.at), &c.id)
				if nums.Take() != nil { // it is first only when no other waits: limitRuns logs it
					c.rank = math.MaxInt64
				}
				return c, err
			}, q, hash, paused, part)
			if err != nil {
				return nil, err
			}
			for _, c := range firsts {
				if best.id == "" || c.compare(best) < 0 {
					best = c
				}
			}
		}
	}
	if best.id == "" {
		return nil, nil
	}
	return x.limitRuns(hash, "r.id = ?", best.id)
}

// limitRuns reads the rows of the runs that match, without a lock. It logs those that
// cannot be read, with the limit key it was asked about or its hash, and goes on.
func (x *sqlTx) limitRuns(limit, cond string, args ...any) (rows []backend.RunRow, err error) {
	got, err := queryAll(x, scanFound, "SELECT "+x.s.rowCols()+" FROM {runs} r WHERE "+cond, args...)
	for _, f := range got {
		if f.bad == nil {
			rows = append(rows, f.row)
			continue
		}
		x.s.warnUnread(x.ctx, "sqlstore: a run of a full limit cannot be read", f.bad.err,
			slog.String("run", string(f.bad.run)), slog.String("limit", limit))
	}
	return rows, err
}
