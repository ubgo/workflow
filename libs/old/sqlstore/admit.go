package sqlstore

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// How a run wins the slots of its limit keys.
//
//  1. An admission locks the row of every key the run names, in the order of the
//     keys' hashes, so that two admissions do not wait for each other in a circle.
//     It writes each cap that changed.
//  2. Room is looked for in the order the run names its keys. With room at all of
//     them it takes a slot of each it does not hold yet. Else it takes none, waits
//     for the first full key, and is given back queued. The memory backend has the
//     same order, so a run waits for the same key there.
//  3. The due runs beside a refused one that name the full key are set aside: they
//     wait for the key too. Else a claim would take each of them, and have each
//     refused, before it got to a run of another key. A free slot wakes them in
//     their order (offers.go).
//  4. A refused run keeps the slots it holds, unless a holder of the full key is
//     itself refused and waiting: then it gives back every one. Else two runs could
//     wait for each other's slots for ever. The run that closes such a circle
//     always finds one, because any holder counts (with a maximum above 1 the
//     circle runs through one of several), because the holders are read once the
//     key's row is locked, in a statement of its own that sees a refusal committed
//     while this one waited, and because a run is marked refused in the write that
//     keeps its slots.

// Admit implements backend.Limiter: a slot of each of the run's keys or none, in
// one write under its lease. A refused run is given back queued: its lease ends and
// no try is counted; one that was asked to cancel ends. It is ErrLeaseLost when the
// run is not running under that lease.
func (b *Backend) Admit(ctx context.Context, a backend.Admission) (ok bool, cs []journal.Change, err error) {
	err = b.s.inTx(ctx, func(x *sqlTx) error {
		ok, cs = false, nil
		st, err := x.Run(a.Run)
		if err != nil {
			return err
		}
		// A claim that settled the run (a cancel request left by a dead
		// holder) keeps its token: only a running run is admitted.
		if st == nil || st.Status != journal.RunRunning || !leased(st, a.Lease) {
			return journal.ErrLeaseLost
		}
		if a.Pin != 0 && a.Pin != st.Pin { // moved since its claim: the keys are of the body it left, and stay stale
			x.passWake(x.rows[a.Run])
		} else {
			if err := x.lockAbove(st); err != nil {
				return err
			}
			if ok, err = x.admit(a); err != nil || ok {
				return err
			}
		}
		cs, err = b.settle(x, a.Lease, journal.Settlement{Run: a.Run, Abandon: true, Unbegun: true})
		return err
	})
	cs, err = committed(cs, err)
	return ok && err == nil, cs, err
}

// lockAbove locks the runs that the end of a run asked to cancel goes to, with the group
// rows of its parent: refused, the run ends here, and limits come after the tree
// (lockorder.go).
func (x *sqlTx) lockAbove(st *journal.RunState) error {
	if !st.CancelAsked {
		return nil
	}
	if err := x.lockParentGroup(st); err != nil {
		return err
	}
	above := slices.Clone(st.AskedBy) // their calls wait for this end: mostly the parent's, after a reset
	if st.Parent != nil {
		above = append(above, st.Parent.Run)
	}
	return x.lockRuns(above)
}

// admit is Admit inside its transaction; false when the run now waits for a key.
func (x *sqlTx) admit(a backend.Admission) (bool, error) {
	offered := x.rows[a.Run].woken
	x.passWake(x.rows[a.Run]) // whatever the answer: the run takes the slot it was woken for, or leaves it
	before, err := x.runLimits(a.Run)
	if err != nil {
		return false, err
	}
	keys := withReserved(a.Keys, before)
	rows, err := x.lockLimits(keys, a.Max, before, offered)
	if err != nil {
		return false, err
	}
	named, err := x.rename(a.Run, before, keys)
	if err != nil {
		return false, err
	}
	x.rows[a.Run].stale = false
	m := x.rows[a.Run]
	for i, k := range keys {
		if named[rows[i].hash].held || rows[i].room(a.Outside[k.Key]) {
			continue
		}
		// The run waits for this key until a claim takes it again.
		m.blocked, m.recheck, m.outside = rows[i].hash, 0, int64(a.Outside[k.Key])
		if at := a.AskAgainAt(x.runs[a.Run].TimeoutFrom); !at.IsZero() {
			m.recheck = nanos(at)
		}
		if rows[i].recapped { // the new cap may make waiters due: they are, before setAside gives them this run's outside count
			if err := x.offer(rows[i].hash, mayBeFewer); err != nil {
				return false, err
			}
		}
		x.limits.changed(rows[i].hash)
		if err := x.setAside(a, rows[i].hash, m); err != nil {
			return false, err
		}
		return false, x.giveWay(a.Run, rows[i].hash, named)
	}
	return true, x.takeSlots(a.Run, rows, named, offered)
}

// lockLimits locks the rows of an admission in one pass, in the order of the keys'
// hashes: those of keys, which it returns in their order, and of the keys the run holds
// a slot of, or was offered one of, and may not name any more (rename and the save give
// those back). In two passes, two runs that each want the key the other gives back would
// wait for each other.
func (x *sqlTx) lockLimits(keys []journal.LimitKey, most map[string]backend.Limit, before map[string]*runLimit, offered string) ([]limitRow, error) {
	at := map[string][]int{} // where each key is in keys; nowhere: the run only holds it, or its offer
	if offered != "" {
		at[offered] = nil
	}
	for h, l := range before {
		if l.held {
			at[h] = nil
		}
	}
	for i, k := range keys {
		h := hashKey(k.Key)
		at[h] = append(at[h], i)
	}
	rows := make([]limitRow, len(keys))
	for _, h := range slices.Sorted(maps.Keys(at)) {
		if len(at[h]) == 0 {
			if err := x.lockHeld(h); err != nil {
				return nil, err
			}
		}
		for _, i := range at[h] {
			k := keys[i]
			c := codeCap(k)
			if l, ok := most[k.Key]; ok && l.Valid() {
				c = limitCap{max: l, from: capByMaxOf}
			}
			var err error
			if rows[i], err = x.lockLimit(k.Key, c); err != nil {
				return nil, err
			}
		}
	}
	return rows, nil
}

// lockHeld locks the row of a key the run holds a slot of, or was offered one of.
func (x *sqlTx) lockHeld(hash string) error {
	if !x.s.pg() {
		return nil // one writer at a time
	}
	return x.lockIDs("SELECT key_hash FROM {limits} WHERE key_hash IN (%s)"+x.forUpdate(), []string{hash})
}

// takeSlots counts the run against each key it holds no slot of yet. The caller has
// locked their rows and found room. offered is the key a claim took the run for.
func (x *sqlTx) takeSlots(run journal.RunID, rows []limitRow, named map[string]*runLimit, offered string) error {
	m := x.rows[run]
	taken := map[string]bool{}
	for _, r := range rows {
		h := r.hash
		if named[h].held || taken[h] { // a key named twice takes one slot
			continue
		}
		taken[h] = true
		others, err := x.takeSlot(run, h)
		if err != nil {
			return err
		}
		if _, err := x.exec("UPDATE {run_limits} SET held = 1 WHERE run = ? AND key_hash = ?", string(run), h); err != nil {
			return err
		}
		m.holds++
		switch n, capped := r.max.N(); {
		case !capped:
			x.limits.freed(h) // no slot is gone, and one offer is: the next waiter has it
		case h == offered && !r.recapped && !others && n-r.held > offerMax:
			x.limits.freed(h) // not every free slot is offered: the next waiter has the place of this one
		case h == offered && !r.recapped && !others:
			x.limits.unchanged(h) // one slot and one offer fewer: the same as before for its other waiters
		default:
			x.limits.changed(h) // the slot taken may have been offered to a waiter
		}
	}
	return nil
}

// takeSlot counts one slot more of the key, and reports whether runs of another part
// than the run's wait for the key: the slot was offered to them too.
func (x *sqlTx) takeSlot(run journal.RunID, hash string) (others bool, err error) {
	st, m := x.runs[run], x.rows[run]
	part := claimGroupOf(m.queue, needsOf(st), st.Flow, st.Pin)
	var n int
	err = x.queryRow(takeSlotSQL, hash, hash, part, hash, part).Scan(&n)
	return n == 1, err
}

// takeSlotSQL is takeSlot in one statement.
const takeSlotSQL = `UPDATE {limits}
	SET held = held + 1
	WHERE key_hash = ?
	RETURNING CASE
		WHEN EXISTS (SELECT 1 FROM {runs} WHERE blocked = ? AND paused = 0 AND part < ?)
			OR EXISTS (SELECT 1 FROM {runs} WHERE blocked = ? AND paused = 0 AND part > ?)
		THEN 1
		ELSE 0
	END`

// setAside marks the runs due beside the refused one that name the full key hash as
// waiting for it, as that run is. Beside is the same queue, needs, flow, priority and
// pin: there the next claim looks, and a run of another pin may not name that key.
// They are read from the claim index, so a refusal costs the same however many
// runs wait for the key already. The caller holds the key's row.
func (x *sqlTx) setAside(a backend.Admission, hash string, m *rowMeta) error {
	now, err := x.now()
	if err != nil {
		return err
	}
	st := x.runs[a.Run]
	again := askAgain(a)
	args := []any{hash}
	args = append(args, again.args...) // twice in the claim time
	args = append(args, again.args...)
	args = append(args, again.args...)
	args = append(args, m.outside)
	args = append(args, m.queue, needsOf(st), st.Flow, -m.priority, st.Pin, nanos(now), setAsideMax)
	args = append(args, hash, hash, nanos(now))
	_, err = x.exec(x.s.setAsideSQL(again.sql), args...)
	return err
}

// setAsideSQL is the statement of setAside, with again the new recheck_at. Its
// arguments are the key, those of again three times, and outside; then the queue,
// needs, flow, rank and pin of the refused run, now and setAsideMax; then the key
// twice, and now.
func (s *Store) setAsideSQL(again string) string {
	// Left as they are: a run that holds a slot (holds), which its own admission
	// decides (giveWay); one that waits for another key, which may be the one that
	// key woke (blocked); one whose keys may not be its keys any more (named, see
	// namedStale); one not due yet, which must take no offer; and one whose operator
	// died, no waiter until a claim has had it (lease_until).
	lock := ""
	if s.pg() { // the marked rows alone: another claim may want the rest
		lock = " FOR UPDATE OF r SKIP LOCKED"
	}
	return `UPDATE {runs}
	SET blocked = ?, claim_at = ` + recheckedAtSQL(again) + `, recheck_at = ` + again + `, outside = ?
	WHERE id IN (
		SELECT r.id
		FROM (
			SELECT id FROM {runs}
			WHERE queue = ? AND needs = ? AND flow = ? AND rank = ? AND pin = ? AND claim_at <= ?
			ORDER BY claim_at, id
			LIMIT ?
		) d
		JOIN {run_limits} l ON l.run = d.id AND l.key_hash = ? AND l.live = 1 AND l.held = 0
		JOIN {runs} r ON r.id = d.id
		WHERE r.status = 'queued' AND (r.blocked IS NULL OR r.blocked = ?)
			AND r.holds = 0 AND r.named = 1 AND r.lease_until = 0 AND r.claim_at <= ?` + lock + `
	)`
}

// setAsideMax bounds one setAside, which runs with the key's row locked.
const setAsideMax = 1000

// giveWay gives back every slot of a run refused at the full key hash, those of the
// library's own keys too, when a holder of that key is itself refused and waiting;
// else the run keeps them. A holder that sleeps or waits for a signal is not
// refused: it goes on. The caller holds the key's row.
func (x *sqlTx) giveWay(run journal.RunID, hash string, named map[string]*runLimit) error {
	m := x.rows[run]
	if m.holds == 0 {
		return nil
	}
	const q = `SELECT EXISTS (
		SELECT 1
		FROM {run_limits} l
		JOIN {runs} r ON r.id = l.run
		WHERE l.key_hash = ? AND l.live = 1 AND l.held = 1 AND r.status = 'queued' AND r.blocked IS NOT NULL
	)`
	var refused bool
	if err := x.queryRow(q, hash).Scan(&refused); err != nil || !refused {
		return err
	}
	var held []string
	for h, l := range named {
		if l.held {
			held = append(held, h)
		}
	}
	slices.Sort(held)
	for _, h := range held {
		if err := x.giveBack(run, h); err != nil {
			return err
		}
		named[h].held = false
		m.holds--
	}
	return nil
}

// withReserved adds to the keys an admission names the library's own ones (they
// start with "~", as the slot of a schedule's SkipIfRunning does) that the run was
// created with: no body computes them, so the run keeps them for good.
func withReserved(keys []journal.LimitKey, named map[string]*runLimit) []journal.LimitKey {
	out := slices.Clone(keys)
	var reserved []journal.LimitKey
	for _, l := range named {
		if backend.ReservedLimit(l.key.Key) && !slices.ContainsFunc(out, func(k journal.LimitKey) bool { return k.Key == l.key.Key }) {
			reserved = append(reserved, l.key)
		}
	}
	slices.SortFunc(reserved, func(a, b journal.LimitKey) int { return strings.Compare(a.Key, b.Key) })
	return append(out, reserved...)
}

// rename makes the run name exactly keys. The slot of a key it no longer names is
// given back; a new key is named, holding none. It changes named, the rows by key
// hash as they were, and returns it.
func (x *sqlTx) rename(run journal.RunID, named map[string]*runLimit, keys []journal.LimitKey) (map[string]*runLimit, error) {
	want := map[string]journal.LimitKey{}
	for _, k := range keys {
		want[hashKey(k.Key)] = k
	}
	var gone []string
	for h := range named {
		if _, ok := want[h]; !ok {
			gone = append(gone, h)
		}
	}
	slices.Sort(gone)
	for _, h := range gone {
		if named[h].held {
			if err := x.giveBack(run, h); err != nil {
				return nil, err
			}
			x.rows[run].holds--
		}
		if _, err := x.exec("DELETE FROM {run_limits} WHERE run = ? AND key_hash = ?", string(run), h); err != nil {
			return nil, err
		}
		delete(named, h)
	}
	for h, k := range want {
		if l := named[h]; l != nil {
			if l.key != k { // the same key, declared otherwise now
				_, err := x.exec("UPDATE {run_limits} SET max_runs = ?, release_waiting = ? WHERE run = ? AND key_hash = ?",
					k.Max, boolInt(k.ReleaseWhileWaiting), string(run), h)
				if err != nil {
					return nil, err
				}
				l.key = k
			}
			continue
		}
		if err := x.nameLimits(run, []journal.LimitKey{k}); err != nil {
			return nil, err
		}
		named[h] = &runLimit{key: k, hash: h}
	}
	return named, nil
}

// lockSkipped locks the rows of the SkipWhenFull keys the runs of one call name, when
// they are more than one, in the order of the keys' hashes, as every write does:
// skipWhenFull goes by the order of the code, run by run. A run whose key names one that
// is there asks for no limit, so its keys are left out. The runs that are there are
// locked first, since limits come last, and then looked up again: one may have ended and
// let its key go. One may be made while this waits: then the start begins again, and
// holds no limit when it waits for that run.
func (x *sqlTx) lockSkipped(runs []backend.NewRun) error {
	if !x.s.pg() || len(skipKeys(runs, nil)) < 2 {
		return nil // SQLite has one writer at a time
	}
	there, err := x.runsByKey(runs)
	if err != nil {
		return err
	}
	if err := x.lockRuns(slices.Collect(maps.Values(there))); err != nil {
		return err
	}
	if there, err = x.runsByKey(runs); err != nil {
		return err
	}
	if len(x.notLocked(slices.Collect(maps.Values(there)))) > 0 {
		return errKeyCame
	}
	x.skipRows = map[string]limitRow{}
	want := skipKeys(runs, there)
	for _, h := range slices.Sorted(maps.Keys(want)) {
		k := want[h]
		if x.skipRows[h], err = x.lockLimitKeepingCap(k.Key, codeCap(k)); err != nil {
			return err
		}
	}
	if there, err = x.runsByKey(runs); err != nil {
		return err
	}
	if len(x.notLocked(slices.Collect(maps.Values(there)))) > 0 {
		return errKeyCame
	}
	return nil
}

// skipKeys are the SkipWhenFull keys, by hash, of the runs whose own key names none of
// there. Of several runs with one key the first counts: its maximum is that of a new row.
func skipKeys(runs []backend.NewRun, there map[string]journal.RunID) map[string]journal.LimitKey {
	out := map[string]journal.LimitKey{}
	for _, nr := range runs {
		if _, ok := there[hashKey(nr.Flow, nr.Key)]; ok && nr.Key != "" {
			continue
		}
		for _, k := range nr.Limits {
			h := hashKey(k.Key)
			if _, ok := out[h]; k.SkipWhenFull && !ok {
				out[h] = k
			}
		}
	}
	return out
}

// runsByKey reads which of the keys of runs name a run that is there, by hash.
func (x *sqlTx) runsByKey(runs []backend.NewRun) (map[string]journal.RunID, error) {
	var hashes []string
	for _, nr := range runs {
		if nr.Key != "" {
			hashes = append(hashes, hashKey(nr.Flow, nr.Key))
		}
	}
	there := map[string]journal.RunID{}
	for part := range slices.Chunk(hashes, lockChunk) {
		got, err := queryAll(x, scanTwo, "SELECT key_hash, id FROM {runs} WHERE key_hash IN ("+marks(len(part))+")", stringArgs(part)...)
		if err != nil {
			return nil, err
		}
		for _, r := range got {
			there[r[0]] = journal.RunID(r[1])
		}
	}
	return there, nil
}

// skipWhenFull refuses a new run with ErrSkipped when a SkipWhenFull key it names is
// full: its queued, running and holding runs fill the cap that SetLimit or a MaxOf
// stored, else the start's own LimitBy maximum, which is written as an admission does:
// a start that is refused takes it back with the rest of its write. An answer of MaxOf
// refuses no start of a key without such runs: only an admission asks again. The key's
// row is locked first, so starts racing for one free slot make one run. It runs in the
// write that makes the run.
func (x *sqlTx) skipWhenFull(keys []journal.LimitKey) error {
	for _, k := range keys {
		if !k.SkipWhenFull {
			continue
		}
		r, locked := x.skipRows[hashKey(k.Key)]
		var err error
		if locked {
			if r, err = x.recap(r, codeCap(k)); err == nil {
				x.skipRows[r.hash] = r
			}
		} else {
			r, err = x.lockLimit(k.Key, codeCap(k))
		}
		if err != nil {
			return err
		}
		c, capped := r.max.N()
		if !capped {
			continue
		}
		var n int
		if err := x.queryRow(holdingSQL, r.hash).Scan(&n); err != nil {
			return err
		}
		if n == 0 && r.from == capByMaxOf {
			continue
		}
		if n >= c {
			return fmt.Errorf("%w: %s holds %d of %d", workflow.ErrSkipped, k.Key, n, c)
		}
	}
	return nil
}
