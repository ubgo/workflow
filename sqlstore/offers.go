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
const waitersSQL = `SELECT id FROM {runs}
	WHERE blocked = ? AND paused = 0 AND part = ? AND wake_at IS NOT NULL AND lease_until = 0
	ORDER BY rank, wake_at, id
	LIMIT ?`

// wakeKind is what a write may have done to the offers of a key.
type wakeKind int

const (
	// moreFree: the key has a slot more to offer. No waiter loses its offer.
	moreFree wakeKind = iota
	// mayBeFewer: the key may have fewer slots to offer than before, or other
	// first waiters. Those behind the first ones lose their offers.
	mayBeFewer
)

// offer is wakeBlocked for one key.
func (x *sqlTx) offer(k string, kind wakeKind) error {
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
	for _, p := range parts {
		n := free
		if capped {
			n = max(free-p.taken, 0)
		}
		// Taken back before it is offered: a waiter whose row another write lets go
		// of in between then has an offer too many. The other way round it has none.
		if kind == mayBeFewer {
			if _, err := x.exec(takeBackSQL+s.skipLocked()+")", k, p.part, takeBackMax, n); err != nil {
				return err
			}
		}
		if n == 0 {
			continue
		}
		give := x.offerFirst
		if !capped {
			give = x.offerNext
		}
		missed, err := give(k, p.part, n)
		if err != nil {
			return err
		}
		passed = passed || missed
	}
	if passed {
		_, err = x.exec("UPDATE {limits} SET rewake = 1 WHERE key_hash = ?", k)
	}
	return err
}

// takeBackMax bounds how many waiters one write takes an offer back from. One
// that keeps its offer too long is refused at its admission, no more.
const takeBackMax = 16

// takeBackSQL takes the offer back from the waiters behind the first ones, whose
// number is its last argument. The lock of the read and a bracket follow it.
const takeBackSQL = `UPDATE {runs}
	SET claim_at = ` + recheckedSQL + `
	WHERE claim_at = wake_at AND id IN (` + waitersSQL + ` OFFSET ?`

// offerFirst makes the first n waiters of a key in a part claimable, and reports
// whether it passed over one that another write holds.
func (x *sqlTx) offerFirst(k, part string, n int64) (missed bool, err error) {
	made, there, err := x.makeDue(waitersSQL, k, part, n)
	return made < there, err
}

// offerNext is offerFirst for a key without a cap. Many of its first waiters are
// due at a time, and each admission adds the next: it writes only those that are
// not due yet, not all of them again.
func (x *sqlTx) offerNext(k, part string, n int64) (missed bool, err error) {
	const notDue = "SELECT id FROM {runs} WHERE id IN (" + waitersSQL + ") AND (claim_at IS NULL OR claim_at <> wake_at)"
	_, there, err := x.makeDue(notDue, k, part, n) // those it made due are not there any more
	return there > 0, err
}

// makeDue makes the runs of first claimable but for those another write holds, and
// answers how many it made due and how many runs first has then: 0 when it cannot
// have passed over one. The arguments of first are k, part and n.
func (x *sqlTx) makeDue(first, k, part string, n int64) (made, there int64, err error) {
	s := x.s
	made, err = x.exec("UPDATE {runs} SET claim_at = "+claimSQL+" WHERE id IN ("+first+s.skipLocked()+")", k, part, n)
	if err != nil {
		return 0, 0, err
	}
	if made > 0 {
		x.due = true // runs waiting for the key may be claimed now
	}
	if !s.pg() || made == n {
		return made, 0, nil
	}
	err = x.queryRow("SELECT COUNT(*) FROM ("+first+") w", k, part, n).Scan(&there)
	return made, there, err
}

// waitingParts lists the parts that have waiters of the key, one index probe
// each, and for each how many of its runs a claim took for a slot of the key and
// were not admitted yet.
func (x *sqlTx) waitingParts(k string) ([]waitingPart, error) {
	const q = `WITH RECURSIVE p AS (
		SELECT MIN(part) AS part FROM {runs} WHERE blocked = ? AND paused = 0
		UNION ALL
		SELECT (SELECT MIN(part) AS part FROM {runs} WHERE blocked = ? AND paused = 0 AND part > p.part)
		FROM p
		WHERE p.part IS NOT NULL
	)
	SELECT p.part, (SELECT COUNT(*) FROM {runs} w WHERE w.woken = ? AND w.part = p.part)
	FROM p
	WHERE p.part IS NOT NULL`
	return queryAll(x, func(sc scanner) (p waitingPart, err error) {
		err = sc.Scan(&p.part, &p.taken)
		return p, err
	}, q, k, k, k)
}

// waitingPart is a part that has waiters of a key, and how many of its runs a
// claim took for a slot of the key and were not admitted yet.
type waitingPart struct {
	part  string
	taken int64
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
		const q = "SELECT key_hash FROM {limits} WHERE rewake = 1 ORDER BY key_hash LIMIT ? FOR UPDATE SKIP LOCKED"
		keys, err := x.strings(q, rewakeMax)
		if err != nil {
			return err
		}
		for _, k := range keys {
			if _, err := x.exec("UPDATE {limits} SET rewake = 0 WHERE key_hash = ?", k); err != nil {
				return err
			}
			x.wake[k] = mayBeFewer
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
	const cols = "max_runs, no_limit, held"
	q, args := "SELECT "+cols+" FROM {limits} WHERE key_hash = ?"+x.forUpdate(), []any{hash}
	if n := x.given[hash]; n > 0 {
		q = `UPDATE {limits}
	SET held = CASE WHEN held > ? THEN held - ? ELSE 0 END
	WHERE key_hash = ?
	RETURNING ` + cols
		args = []any{n, n, hash}
	}
	var maxRuns, noLimit, held int64
	err = x.queryRow(q, args...).Scan(&maxRuns, &noLimit, &held)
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
