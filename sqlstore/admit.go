package sqlstore

import (
	"context"
	"fmt"
	"slices"
	"sort"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// Admit implements backend.Limiter: all of the run's keys or none, in one
// transaction under its lease. A refused run is given back queued in the
// same transaction: its lease ends and no try is counted, and it ends there
// when it was asked to cancel.
func (b *Backend) Admit(ctx context.Context, a backend.Admission) (ok bool, cs []journal.Change, err error) {
	relock := false // set when a first try found it must end the run
	err = b.s.inTx(ctx, func(ctx context.Context, x *sqlTx) error {
		ok, cs = false, nil
		if relock { // it ends here, so its subtree comes first (design 6.5)
			if _, err := x.lockTree(a.Run); err != nil {
				return err
			}
		}
		st, err := x.Run(a.Run)
		if err != nil {
			return err
		}
		// A claim that settled the run (a cancel request left by a dead
		// holder) keeps its token: only a running run is admitted.
		if st == nil || st.Status != journal.RunRunning || !leased(st, a.Lease) {
			return journal.ErrLeaseLost
		}
		if ok, err = x.admit(a); err != nil || ok {
			return err
		}
		cs, err = b.settle(ctx, x, a.Lease, journal.Settlement{Run: a.Run, Abandon: true, Unbegun: true}, &relock)
		return err
	})
	cs, err = committed(cs, err)
	return ok && err == nil, cs, err
}

// admit is Admit inside its transaction.
func (x *sqlTx) admit(a backend.Admission) (bool, error) {
	offered := x.rows[a.Run].woken
	x.passWake(x.rows[a.Run]) // whatever the answer: the run takes the slot it was woken for, or leaves it
	before, err := x.runLimits(a.Run)
	if err != nil {
		return false, err
	}
	keys := withReserved(a.Keys, before)
	named, err := x.rename(a.Run, before, keys)
	if err != nil {
		return false, err
	}
	x.rows[a.Run].stale = false
	// Every cap is written before room is checked, the rows locked in key
	// hash order so two admissions never wait on each other; room is then
	// checked in the admission's own order, so the run waits for the first
	// full key it names, as on the memory backend.
	order := make([]int, len(keys))
	for i := range order {
		order[i] = i
	}
	sort.Slice(order, func(i, j int) bool { return hashKey(keys[order[i]].Key) < hashKey(keys[order[j]].Key) })
	rows := make([]limitRow, len(keys))
	for _, i := range order {
		k := keys[i]
		c := limitCap{max: backend.MaxRuns(k.Max), byCode: true}
		if l, ok := a.Max[k.Key]; ok && l.Valid() {
			c = limitCap{max: l}
		}
		if rows[i], err = x.lockLimit(k.Key, c, false); err != nil {
			return false, err
		}
	}
	m := x.rows[a.Run]
	for i, k := range keys {
		if named[rows[i].hash].held || rows[i].room(a.Outside[k.Key]) {
			continue
		}
		// The run waits for this key until a claim takes it again; it is
		// claimable while the key has a free slot (full only beside holders
		// outside: due again at once, as on the memory backend).
		m.blocked, m.recheck, m.outside = rows[i].hash, 0, int64(a.Outside[k.Key])
		if !a.RecheckAt.IsZero() {
			m.recheck = nanos(a.RecheckAt)
		}
		if rows[i].recapped { // it may have made waiters due: they wait on beside this run's outside count
			if err := x.wakeOnly(rows[i].hash); err != nil {
				return false, err
			}
		}
		x.wake[rows[i].hash] = true
		if err := x.setAside(a.Run, rows[i].hash, m); err != nil {
			return false, err
		}
		return false, x.giveWay(a.Run, rows[i].hash, named)
	}
	return true, x.takeSlots(a.Run, rows, named, offered)
}

// takeSlots counts the run against each key it holds no slot of yet, whose rows
// are locked and have room. offered is the key a claim took the run for.
func (x *sqlTx) takeSlots(run journal.RunID, rows []limitRow, named map[string]*runLimit, offered string) error {
	s, m := x.s, x.rows[run]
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
		if _, err := x.tx.ExecContext(x.ctx, s.sql("UPDATE "+s.name(tblRunLimits)+" SET held = 1 WHERE run = ? AND key_hash = ?"), string(run), h); err != nil {
			return err
		}
		m.holds++
		switch _, capped := r.max.N(); {
		case !capped:
			x.freed(h) // no slot is gone, and one offer is: the next waiter has it
		case h == offered && !r.recapped && !others:
			delete(x.wake, h) // one slot and one offer fewer: the same as before for its other waiters
		default:
			x.wake[h] = true // the slot taken may have been offered to a waiter
		}
	}
	return nil
}

// takeSlot counts one slot more of the key, and reports whether runs of another
// part than the run's wait for the key: the slot was offered to them too.
func (x *sqlTx) takeSlot(run journal.RunID, hash string) (others bool, err error) {
	s := x.s
	st, m := x.runs[run], x.rows[run]
	part := claimGroupOf(m.queue, needsOf(st), st.Flow, st.Pin)
	waits := "EXISTS (SELECT 1 FROM " + s.name(tblRuns) + " WHERE blocked = ? AND paused = 0 AND part "
	q := s.sql("UPDATE " + s.name(tblLimits) + " SET held = held + 1 WHERE key_hash = ? RETURNING CASE WHEN " + waits + "< ?) OR " + waits + "> ?) THEN 1 ELSE 0 END")
	var n int
	err = x.tx.QueryRowContext(x.ctx, q, hash, hash, part, hash, part).Scan(&n)
	return n == 1, err
}

// setAside marks the runs due beside the refused one, run, that name the full
// key hash as waiting for it, as run is: a claim passes over them, and a free
// slot wakes them in their order. Else a claim would take each of them, and have
// each refused, before it got to a run of another key (design 6.8). Beside means
// the same queue, needs, flow, priority and pin: that is where the next claim
// looks, and it is read from the claim index, so a refusal costs the same however
// many runs wait for the key already. A run of another pin may not be limited by
// that key at all, and neither may one that was moved or went on with another
// input since it named its keys (namedStale). A run that holds a slot is left to its own
// admission (giveWay), one that waits for another key may be the one that key
// woke, one that is not due yet must not take a wake, and one whose operator died
// is in no line (waitersSQL) until a claim has had it.
func (x *sqlTx) setAside(run journal.RunID, hash string, m *rowMeta) error {
	now, err := x.now()
	if err != nil {
		return err
	}
	s := x.s
	t := s.name(tblRuns)
	st := x.runs[run]
	var recheck any
	claim, args := "NULL", []any{hash}
	if m.recheck != 0 {
		recheck, claim = m.recheck, "CASE WHEN wake_at > ? THEN wake_at ELSE CAST(? AS BIGINT) END"
		args = append(args, m.recheck, m.recheck)
	}
	args = append(args, recheck, m.outside, m.queue, needsOf(st), st.Flow, -m.priority, st.Pin, nanos(now), setAsideMax, hash, hash, nanos(now))
	of := ""
	if s.pg() { // the marked rows alone: another claim may want the rest
		of = " FOR UPDATE OF r SKIP LOCKED"
	}
	q := s.sql("UPDATE " + t + " SET blocked = ?, claim_at = " + claim + ", recheck_at = ?, outside = ? WHERE id IN (SELECT r.id FROM" +
		" (SELECT id FROM " + t + " WHERE queue = ? AND needs = ? AND flow = ? AND rank = ? AND pin = ? AND claim_at <= ? ORDER BY claim_at, id LIMIT ?) d" +
		" JOIN " + s.name(tblRunLimits) + " l ON l.run = d.id AND l.key_hash = ? AND l.live = 1 AND l.held = 0 JOIN " + t + " r ON r.id = d.id" +
		" WHERE r.status = 'queued' AND (r.blocked IS NULL OR r.blocked = ?) AND r.holds = 0 AND r.named = 1 AND r.lease_until = 0 AND r.claim_at <= ?" + of + ")")
	_, err = x.tx.ExecContext(x.ctx, q, args...)
	return err
}

// setAsideMax bounds one setAside, which runs with the key's row locked.
const setAsideMax = 1000

// giveWay is called for a run refused at the full key hash. It keeps the slots
// it holds, unless a holder of that key is itself refused and waiting: then it
// gives back every one, its "~" keys too, and each key wakes who waits for it.
// Else two runs could wait for each other's slots for ever (design 6.8). The
// run that closes such a circle always finds one, on two conditions:
//
//   - any holder counts, not all: with a maximum above 1 the circle runs
//     through one of several;
//   - the holders are read once the key's row is locked, in a statement of its
//     own, so it sees a refusal that was committed while this one waited; and a
//     run is marked refused (blocked) in the write that keeps its slots.
//
// A holder that sleeps or waits for a signal is not refused: it goes on.
func (x *sqlTx) giveWay(run journal.RunID, hash string, named map[string]*runLimit) error {
	m := x.rows[run]
	if m.holds == 0 {
		return nil
	}
	s := x.s
	var refused bool
	q := s.sql("SELECT EXISTS (SELECT 1 FROM " + s.name(tblRunLimits) + " l JOIN " + s.name(tblRuns) + " r ON r.id = l.run" +
		" WHERE l.key_hash = ? AND l.live = 1 AND l.held = 1 AND r.status = 'queued' AND r.blocked IS NOT NULL)")
	if err := x.tx.QueryRowContext(x.ctx, q, hash).Scan(&refused); err != nil || !refused {
		return err
	}
	var held []string
	for h, l := range named {
		if l.held {
			held = append(held, h)
		}
	}
	sort.Strings(held)
	for _, h := range held {
		if err := x.giveBack(run, h); err != nil {
			return err
		}
		named[h].held = false
		m.holds--
	}
	return nil
}

// withReserved adds to the keys an Admission names the library's own keys
// (starting with "~", a schedule's SkipIfRunning slot) the run was created
// with: no body computes them, so the run keeps them for good.
func withReserved(keys []journal.LimitKey, named map[string]*runLimit) []journal.LimitKey {
	out := slices.Clone(keys)
	var reserved []journal.LimitKey
	for _, l := range named {
		if backend.ReservedLimit(l.key.Key) && !slices.ContainsFunc(out, func(k journal.LimitKey) bool { return k.Key == l.key.Key }) {
			reserved = append(reserved, l.key)
		}
	}
	sort.Slice(reserved, func(i, j int) bool { return reserved[i].Key < reserved[j].Key })
	return append(out, reserved...)
}

// rename makes the run name exactly keys: a key it no longer names is
// dropped and its slot given back; a new one is named, holding none. It
// returns the rows as they stand after, by key hash.
func (x *sqlTx) rename(run journal.RunID, named map[string]*runLimit, keys []journal.LimitKey) (map[string]*runLimit, error) {
	want := map[string]journal.LimitKey{}
	for _, k := range keys {
		want[hashKey(k.Key)] = k
	}
	s := x.s
	var gone []string
	for h := range named {
		if _, ok := want[h]; !ok {
			gone = append(gone, h)
		}
	}
	sort.Strings(gone)
	for _, h := range gone {
		if named[h].held {
			if err := x.giveBack(run, h); err != nil {
				return nil, err
			}
			x.rows[run].holds--
		}
		if _, err := x.tx.ExecContext(x.ctx, s.sql("DELETE FROM "+s.name(tblRunLimits)+" WHERE run = ? AND key_hash = ?"), string(run), h); err != nil {
			return nil, err
		}
		delete(named, h)
	}
	for h, k := range want {
		if l := named[h]; l != nil {
			if l.key != k { // the same key, declared otherwise now
				_, err := x.tx.ExecContext(x.ctx, s.sql("UPDATE "+s.name(tblRunLimits)+" SET max_runs = ?, release_waiting = ? WHERE run = ? AND key_hash = ?"),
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

// skipWhenFull refuses a new run, in Create's own transaction, when a
// SkipWhenFull key it names is full: its queued, running and holding runs
// fill the stored cap, else the key's LimitBy maximum. The key's row is
// locked first (made when the key has none), so starts racing for one
// free slot make one run (design 6.2, 6.8).
func (x *sqlTx) skipWhenFull(keys []journal.LimitKey) error {
	for _, k := range keys {
		if !k.SkipWhenFull {
			continue
		}
		r, err := x.lockLimit(k.Key, limitCap{max: backend.MaxRuns(k.Max), byCode: true}, true)
		if err != nil {
			return err
		}
		c, capped := r.max.N()
		if !capped {
			continue
		}
		var n int
		if err := x.tx.QueryRowContext(x.ctx, x.s.sql(holdingSQL(x.s)), r.hash).Scan(&n); err != nil {
			return err
		}
		if n >= c {
			return fmt.Errorf("%w: %s holds %d of %d", workflow.ErrSkipped, k.Key, n, c)
		}
	}
	return nil
}
