package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"maps"
	"slices"
)

// wakeBlocked offers the free slots of the keys this write changed (x.wake) to
// the runs that wait for them: it makes the first waiters claimable, by
// priority, then due time, then id (the claim's order), in each part (the runs
// one worker can claim alike, so waiters no worker serves hide no other). A key
// offers a part as many slots as it has free, less the runs of that part a claim
// took for one and whose admission has not come yet (woken): a waiter more would
// be claimed only to be refused, under the lock every other run of the key needs
// (6.8). It goes through the index (blocked, paused, part, rank, wake_at, id),
// so a freed slot costs the same with 100,000 waiters as with ten (6.9, C4), and
// a paused waiter is never read.
//
// An offer ends in one of three ways, and then the next waiter gets it: the run's
// admission took another key's slot or none (admit), the write that ended its
// claim without one, or, unclaimed, the write that took it off the key (writeRow).
// An admission that takes the slot it was offered changes nothing for the others.
// A worker that dies in between leaves the offer with its run until the lease
// ends; the claim that takes that run on is one that could have taken any waiter
// of its part. So a write after which no such claim can take the run passes the
// offer on: a move to another version (move), and a claim that cannot read it
// (passOver). A pause covers whole parts, so it takes no offer from another.
//
// The key's row is locked first, so the count of its slots holds until the
// commit. From then on this never waits for a waiter's row: a write that holds
// one (a cancel, a signal, a move) asks for the key's row next, and the two
// would wait for each other. Such a waiter is passed over: the write that
// holds it wakes the key when it commits, and the key is marked for the case
// that it does not (finishWakes).
func (x *sqlTx) wakeBlocked() error {
	for _, k := range slices.Sorted(maps.Keys(x.wake)) {
		if err := x.offer(k, x.wake[k]); err != nil {
			return err
		}
	}
	clear(x.wake)
	return nil
}

// waitersSQL are the waiters of one key in one part, first come first, to be
// followed by the bounds of the read. One an operator holds cannot take a slot:
// it is due when that lease ends (claimTimes), and its return wakes the key.
func (s *Store) waitersSQL(cols string) string {
	return "SELECT " + cols + " FROM " + s.name(tblRuns) + " WHERE blocked = ? AND paused = 0 AND part = ? AND wake_at IS NOT NULL AND lease_until = 0 ORDER BY rank, wake_at, id LIMIT ?"
}

// offer is wakeBlocked for one key. With fewer the key may have fewer slots to
// offer than before, or other first waiters: those behind them lose theirs.
func (x *sqlTx) offer(k string, fewer bool) error {
	s := x.s
	free, capped, err := x.takeCount(k)
	if err != nil {
		return err
	}
	parts, err := x.waitingParts(k)
	if err != nil {
		return err
	}
	passed := false
	for part, taken := range parts {
		n := free
		if capped {
			n = max(free-taken, 0)
		}
		// Taken back before it is offered: a waiter whose row another write lets go
		// of in between then has an offer too many. The other way round it has none.
		if fewer {
			q := s.sql("UPDATE " + s.name(tblRuns) + " SET claim_at = " + recheckedSQL + " WHERE claim_at = wake_at AND id IN (" + s.waitersSQL("id") + " OFFSET ?" + s.skipLocked() + ")")
			if _, err := x.tx.ExecContext(x.ctx, q, k, part, takeBackMax, n); err != nil {
				return err
			}
		}
		if n > 0 {
			missed, err := x.offerFirst(k, part, n, capped)
			if err != nil {
				return err
			}
			passed = passed || missed
		}
	}
	if passed {
		_, err = x.tx.ExecContext(x.ctx, s.sql("UPDATE "+s.name(tblLimits)+" SET rewake = 1 WHERE key_hash = ?"), k)
	}
	return err
}

// takeBackMax bounds how many waiters one write takes an offer back from. One
// that keeps its offer too long is refused at its admission, no more.
const takeBackMax = 16

// offerFirst makes the first n waiters of a key in a part claimable, and reports
// whether it passed over one that another write holds. A key without a cap has
// many due at a time, and each admission adds the next: it writes only those that
// are not due yet, not all of them again.
func (x *sqlTx) offerFirst(k, part string, n int64, capped bool) (missed bool, err error) {
	s := x.s
	first := s.waitersSQL("id")
	if !capped {
		first = "SELECT id FROM " + s.name(tblRuns) + " WHERE id IN (" + first + ") AND (claim_at IS NULL OR claim_at <> wake_at)"
	}
	res, err := x.tx.ExecContext(x.ctx, s.sql("UPDATE "+s.name(tblRuns)+" SET claim_at = "+s.claimSQL()+" WHERE id IN ("+first+s.skipLocked()+")"), k, part, n)
	if err != nil {
		return false, err
	}
	made, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	if made > 0 {
		x.due = true // runs waiting for the key may be claimed now
	}
	if !s.pg() || made == n {
		return false, nil
	}
	var want int64
	err = x.tx.QueryRowContext(x.ctx, s.sql("SELECT COUNT(*) FROM ("+first+") w"), k, part, n).Scan(&want)
	if !capped {
		made = 0 // the ones it made due are not among them any more
	}
	return made < want, err
}

// waitingParts lists the parts that have waiters of the key, one index probe
// each, and for each how many of its runs a claim took for a slot of the key and
// were not admitted yet.
func (x *sqlTx) waitingParts(k string) (map[string]int64, error) {
	t := x.s.name(tblRuns)
	const least = "SELECT MIN(part) AS part FROM "
	rows, err := x.tx.QueryContext(x.ctx, x.s.sql("WITH RECURSIVE p AS ("+least+t+" WHERE blocked = ? AND paused = 0 UNION ALL SELECT ("+least+t+" WHERE blocked = ? AND paused = 0 AND part > p.part) FROM p WHERE p.part IS NOT NULL)"+
		" SELECT p.part, (SELECT COUNT(*) FROM "+t+" w WHERE w.woken = ? AND w.part = p.part) FROM p WHERE p.part IS NOT NULL"), k, k, k)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]int64{}
	for rows.Next() {
		var part string
		var n int64
		if err := rows.Scan(&part, &n); err != nil {
			return nil, err
		}
		out[part] = n
	}
	return out, rows.Err()
}

// wakeOnly is wakeBlocked for one key, now; the others wait for the commit.
func (x *sqlTx) wakeOnly(hash string) error {
	later := x.wake
	x.wake = map[string]bool{hash: true}
	err := x.wakeBlocked()
	x.wake = later
	return err
}

// rewakeMax is how many keys one finishWakes wakes again.
const rewakeMax = 32

// finishWakes wakes again the keys whose freed slot passed over a waiter that
// another write held. That write wakes the key itself when it commits; this is
// for the one that rolled back, or whose process died, and left the waiter
// beside a free slot. SQLite's writes go one at a time, so none is ever passed
// over there.
func (b *Backend) finishWakes(ctx context.Context) error {
	s := b.s
	return s.inTxLane(ctx, laneClaim, func(_ context.Context, x *sqlTx) error {
		keys, err := x.strings("SELECT key_hash FROM "+s.name(tblLimits)+" WHERE rewake = 1 ORDER BY key_hash LIMIT ? FOR UPDATE SKIP LOCKED", rewakeMax)
		if err != nil {
			return err
		}
		for _, k := range keys {
			if _, err := x.tx.ExecContext(x.ctx, s.sql("UPDATE "+s.name(tblLimits)+" SET rewake = 0 WHERE key_hash = ?"), k); err != nil {
				return err
			}
			x.wake[k] = true
		}
		return nil
	})
}

// wakeWithoutCap is how many waiters of a key with no stored cap (or with
// "no limit") one wake makes claimable; each that ends lets go of nothing,
// so the next are woken as the ones before them are claimed and end.
const wakeWithoutCap = 256

// takeCount locks a key's row, lowers its count by the slots this write gave
// back, and answers how many are free here (holders outside this engine aside,
// which each waiter's claimSQL counts): its cap less the slots held, never below
// 0; wakeWithoutCap, capped false, for a key with no stored cap or no limit.
func (x *sqlTx) takeCount(hash string) (free int64, capped bool, err error) {
	s := x.s
	const cols = "max_runs, no_limit, held"
	q, args := "SELECT "+cols+" FROM "+s.name(tblLimits)+" WHERE key_hash = ?"+x.forUpdate(), []any{hash}
	if n := x.given[hash]; n > 0 {
		q, args = "UPDATE "+s.name(tblLimits)+" SET held = CASE WHEN held > ? THEN held - ? ELSE 0 END WHERE key_hash = ? RETURNING "+cols, []any{n, n, hash}
	}
	var maxRuns, noLimit, held int64
	err = x.tx.QueryRowContext(x.ctx, s.sql(q), args...).Scan(&maxRuns, &noLimit, &held)
	delete(x.given, hash)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return wakeWithoutCap, false, nil
	case err != nil:
		return 0, false, err
	case noLimit == 1:
		return wakeWithoutCap, false, nil
	}
	return max(maxRuns-held, 0), true, nil
}
