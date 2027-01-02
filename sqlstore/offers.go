package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"

	"github.com/ubgo/workflow/sqlstore/internal/dbx"
)

// How a free slot of a limit key reaches the runs that wait for it. Which run gets it
// is listed in engine/backend/limit.go: package memory has the same rules, in Go. This
// is how they are kept in SQL.
//
//  1. The blocked column of a waiter names its key. An offer is a claim_at that is set:
//     a claim finds no other waiter (claimTimes).
//  2. A write that changes a key's free slots or its waiters notes the key (wake).
//     When it saves, wakeBlocked locks the row of each such key, so the count of
//     its slots holds until the commit.
//  3. The woken column of a claimed run names the key whose offer it took, until its
//     admission. One offer too many would be claimed only to be refused, under the lock
//     every other run of the key needs. An admission that takes the slot it was offered
//     changes nothing for the others, unless there are free slots beyond offerMax.
//  4. A run whose worker dies keeps its offer until the lease ends: the claim that
//     takes it on could have taken any waiter of its part. A write after which no
//     such claim can take it passes the offer on: a move to another version, and a
//     claim that cannot read the run. A pause covers whole parts, so it takes no
//     offer from another.
//  5. An offer never waits for a waiter's row. A write that holds one (a cancel, a
//     signal, a move) asks for the key's row next, and the two would wait for each
//     other. It passes over that waiter and marks the key (rewake). The write that
//     holds the row wakes the key when it commits; for one that never does,
//     a later claim wakes it (finishWakes).
//  6. A write offers no part more than its first offerMax waiters, and writes only those
//     that have no offer yet. So neither a cap raised by thousands nor the runs that
//     end under it make a long write, and each admission brings in the next waiter.
//     Workers that die with offerMax runs of a part before an admission hold up the
//     waiters behind them until their leases end.
//
// The waiters are read through an index of their own, so a freed slot costs the
// same with 100,000 waiters as with ten, and a paused waiter is never read.

// wakeBlocked offers the free slots of the keys this write changed to the runs that
// wait for them, one key after the other in the order of their hashes. It comes
// last in a write: from then on the transaction holds the rows of those keys.
func (x *sqlTx) wakeBlocked() error {
	for k, kind := range x.limits.toOffer() {
		if err := x.offer(k, kind); err != nil {
			return err
		}
	}
	clear(x.limits.wake)
	return nil
}

// waitersSQL reads the first waiters of a key in a part: the key, the part and how
// many. One an operator holds is not among them: it cannot take a slot, and its
// return wakes the key.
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
			n = min(max(free-p.taken, 0), offerMax)
		}
		// Taken back first, then offered: a waiter whose row another write lets go of
		// in between has an offer too many then. The other way round it has none.
		if kind == mayBeFewer {
			if _, err := x.exec(takeBackSQL+s.base.IDInFree(waitersSQL+" OFFSET ?"), k, p.part, takeBackMax, n); err != nil {
				return err
			}
		}
		if n == 0 {
			continue
		}
		missed, err := x.offerFirst(k, p.part, n)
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

// takeBackMax bounds how many waiters one write takes an offer back from. One that
// keeps its offer too long is refused at its admission, and nothing else happens.
const takeBackMax = 16

// takeBackSQL takes the offer back from the waiters behind the first ones, whose
// number is its last argument. Which they are (IDInFree) follows it.
const takeBackSQL = `UPDATE {runs}
	SET claim_at = ` + recheckedSQL + `
	WHERE claim_at = wake_at AND `

// offerFirst makes the first n waiters of a key in a part claimable, and reports
// whether it passed over one that another write holds. It writes and locks only those
// that are not due yet: mostly one, also when hundreds are due already. For each one it
// passed over, a waiter behind them gets the slot.
func (x *sqlTx) offerFirst(k, part string, n int64) (missed bool, err error) {
	const notDue = "SELECT id FROM {runs} WHERE id IN (" + waitersSQL + ") AND " + claimChanges
	made, err := x.makeDue(notDue, k, part, n)
	if err != nil || !x.s.pg() || made == n {
		return false, err
	}
	var there int64 // those it made due are not there any more
	if err := x.queryRow("SELECT COUNT(*) FROM ("+notDue+") w", k, part, n).Scan(&there); err != nil || there == 0 {
		return false, err
	}
	_, err = x.makeDue(waitersSQL, k, part, n)
	return true, err
}

// claimChanges is the condition that a waiter's claim_at is not what an offer makes it.
// NULL counts as a value: a waiter that has none and gets none is not changed.
const claimChanges = "(claim_at IS DISTINCT FROM " + claimSQL + ")"

// makeDue makes the runs of first claimable but for those another write holds, and
// answers how many it wrote. The arguments of first are k, part and n.
func (x *sqlTx) makeDue(first, k, part string, n int64) (made int64, err error) {
	made, err = x.exec("UPDATE {runs} SET claim_at = "+claimSQL+" WHERE "+x.s.base.IDInFree(first)+" AND "+claimChanges, k, part, n)
	if made > 0 {
		x.due = true // runs waiting for the key may be claimed now
	}
	return made, err
}

// waitingParts lists the parts that have waiters of the key: one probe of the index
// for each, however many wait. The caller holds the key's row.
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

// finishWakes wakes the keys marked because an offer passed over a waiter that
// another write held. That write wakes the key when it commits; this is for one
// that rolled back or died, and left the waiter beside a free slot. SQLite writes
// one at a time and marks none.
func (b *Backend) finishWakes(ctx context.Context) error {
	s := b.s
	return s.inTxLane(ctx, laneClaim, func(x *sqlTx) error {
		const q = "SELECT key_hash FROM {limits} WHERE rewake = 1 ORDER BY key_hash LIMIT ? FOR UPDATE SKIP LOCKED"
		keys, err := x.strings(q, rewakeMax)
		if err != nil {
			return err
		}
		for _, k := range keys {
			if _, err := x.exec("UPDATE {limits} SET rewake = 0 WHERE key_hash = ?", k); err != nil {
				return err
			}
			x.limits.changed(k)
		}
		return nil
	})
}

// offerMax is how many waiters of a part have an offer at a time, when the key has more
// free slots or no cap. The next ones follow as these are admitted.
const offerMax = 256

// takeCount locks a key's row, lowers its count by the slots this write gave back,
// and answers how many are free: offerMax for a key without a cap. It leaves
// out the holders outside this engine: claimSQL counts those of each waiter. A count that
// holds no number, which SQLite allows, stays as it is: the text minus one is -1 there, a
// good number that gives out slots nobody has.
func (x *sqlTx) takeCount(hash string) (free int64, capped bool, err error) {
	const cols = "lkey, max_runs, no_limit, held"
	q, args := "SELECT "+cols+" FROM {limits} WHERE key_hash = ?"+x.forUpdate(), []any{hash}
	if n := x.limits.takeGiven(hash); n > 0 {
		q = `UPDATE {limits}
	SET held = CASE WHEN held + 0 <> held THEN held WHEN held > ? THEN held - ? ELSE 0 END
	WHERE key_hash = ?
	RETURNING ` + cols
		args = []any{n, n, hash}
	}
	var (
		key                    string
		maxRuns, noLimit, held int64
		nums                   dbx.Numbers
	)
	err = x.queryRow(q, args...).Scan(&key, nums.Into("max_runs", &maxRuns), nums.Into("no_limit", &noLimit), nums.Into("held", &held))
	bad := nums.Take()
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return offerMax, false, nil
	case err != nil:
		return 0, false, err
	case bad != nil: // it has no slot to offer, and the write, a claim of other runs maybe, goes on
		x.s.warnUnread(x.ctx, "sqlstore: the row of a limit could not be read, and the runs that wait for it are not woken; mend it, then call SetLimit", bad,
			slog.String("limit", key), slog.String("row", "limit"))
		return 0, true, nil
	case noLimit == 1:
		return offerMax, false, nil
	}
	return max(maxRuns-held, 0), true, nil
}
