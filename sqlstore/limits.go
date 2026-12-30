package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

// A limit key's row (limitsTable) holds its cap and the count of slots
// held; a run's rows (runLimitsTable) name the keys it counts against and
// which of their slots it holds. Every change of a count is a statement
// under the key row's lock, taken in key order, in the transaction that
// changes the run (C4): admission, and every write that stops, parks,
// resets or resumes a run.

// SetLimit implements engine.Limiter. Runs waiting for a slot of the key
// are made due, so a raised cap admits them.
func (b *Backend) SetLimit(ctx context.Context, key string, l engine.Limit) error {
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
	max  engine.Limit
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
	max    engine.Limit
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
	r.max = engine.Max(int(maxRuns))
	if none == 1 {
		r.max = engine.NoLimit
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

// release gives back a run's slots: every one, or with parked only those
// whose limit lets go while the run waits. The runs waiting for a slot of
// those keys are made due when the transaction saves. A run that gives back
// every slot starts over at its next admission, so it waits for no key either.
func (x *sqlTx) release(run journal.RunID, parked bool) error {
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
		if err := x.giveBack(run, h); err != nil {
			return err
		}
		m.holds--
	}
	return nil
}

// unblock forgets the full key the run's last admission was refused for: what
// the run names may have changed since, and only an admission can say.
func (m *rowMeta) unblock() { m.blocked, m.recheck, m.outside = "", 0, 0 }

// giveBack returns one slot a run holds.
func (x *sqlTx) giveBack(run journal.RunID, hash string) error {
	s := x.s
	if _, err := x.tx.ExecContext(x.ctx, s.sql("UPDATE "+s.name(tblLimits)+" SET held = held - 1 WHERE key_hash = ? AND held > 0"), hash); err != nil {
		return err
	}
	if _, err := x.tx.ExecContext(x.ctx, s.sql("UPDATE "+s.name(tblRunLimits)+" SET held = 0 WHERE run = ? AND key_hash = ?"), string(run), hash); err != nil {
		return err
	}
	x.wake[hash] = true
	return nil
}

// wakeWithoutCap is how many waiters of a key with no stored cap (or with
// "no limit") one wake makes claimable; each that ends lets go of nothing,
// so the next are woken as the ones before them are claimed and end.
const wakeWithoutCap = 256

// wakeBlocked brings the claim index up to date for the runs waiting for a
// key whose free slots this write changed, or whose wake it passes on. It
// rewrites the claim time of the first waiters only, by priority, then due
// time, then id (the claim's order): as many as the key has free slots plus
// claimSlack, in each part (the runs one worker can claim alike, so waiters no
// worker serves hide no other). It goes through the index (blocked, paused,
// part, rank, wake_at, id), so a freed slot costs the same with 100,000
// waiters as with ten (6.9, C4), and a paused waiter is never read. Each of
// them gets the claim time its own columns give (claimSQL): due now while the
// key has room, the rechecked time while it is full again, which also takes
// back the waiters an earlier wake made claimable. The rest keep their claim
// time until a later wake reaches them. A woken waiter that does not take the
// slot wakes the next: at its admission, or by the write that ends its claim
// without one (passWake), or, unclaimed, by the write that takes it off the
// key (writeRow); a pause covers whole parts, so it takes no wake from another.
//
// The key's row is locked first, so the count of its slots holds until the
// commit. From then on this never waits for a waiter's row: a write that holds
// one (a cancel, a signal, a move) asks for the key's row next, and the two
// would wait for each other. Such a waiter is passed over: the write that
// holds it wakes the key when it commits, and the key is marked for the case
// that it does not (finishWakes).
func (x *sqlTx) wakeBlocked() error {
	if len(x.wake) == 0 {
		return nil
	}
	keys := make([]string, 0, len(x.wake))
	for k := range x.wake {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	s := x.s
	t := s.name(tblRuns)
	const waiting = "blocked = ? AND paused = 0"
	first := "SELECT id FROM " + t + " WHERE " + waiting + " AND part = ? AND wake_at IS NOT NULL ORDER BY rank, wake_at, id LIMIT ?"
	skip := ""
	if s.pg() {
		skip = " FOR UPDATE SKIP LOCKED"
	}
	q := s.sql("UPDATE " + t + " SET claim_at = " + s.claimSQL() + " WHERE id IN (" + first + skip + ")")
	for _, k := range keys {
		free, err := x.freeSlots(k)
		if err != nil {
			return err
		}
		parts, err := x.distinct("part", waiting, []any{k})
		if err != nil {
			return err
		}
		passed := false
		for _, part := range parts {
			res, err := x.tx.ExecContext(x.ctx, q, k, part, free+claimSlack)
			if err != nil {
				return err
			}
			n, err := res.RowsAffected()
			if err != nil {
				return err
			}
			if free == 0 {
				continue
			}
			if n > 0 {
				x.due = true // runs waiting for the key may be claimed now
			}
			if s.pg() && !passed {
				var want int64
				if err := x.tx.QueryRowContext(x.ctx, s.sql("SELECT COUNT(*) FROM ("+first+") w"), k, part, free+claimSlack).Scan(&want); err != nil {
					return err
				}
				passed = n < want
			}
		}
		if passed {
			if _, err := x.tx.ExecContext(x.ctx, s.sql("UPDATE "+s.name(tblLimits)+" SET rewake = 1 WHERE key_hash = ?"), k); err != nil {
				return err
			}
		}
	}
	clear(x.wake)
	return nil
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

// freeSlots is how many slots of a key are free here (holders outside this
// engine aside, which each waiter's claimSQL counts): its cap less the
// slots held, never below 0; wakeWithoutCap for a key with no stored cap
// or no limit.
func (x *sqlTx) freeSlots(hash string) (int64, error) {
	s := x.s
	var maxRuns, noLimit, held int64
	err := x.tx.QueryRowContext(x.ctx, s.sql("SELECT max_runs, no_limit, held FROM "+s.name(tblLimits)+" WHERE key_hash = ?"+x.forUpdate()), hash).Scan(&maxRuns, &noLimit, &held)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return wakeWithoutCap, nil
	case err != nil:
		return 0, err
	case noLimit == 1:
		return wakeWithoutCap, nil
	}
	return max(maxRuns-held, 0), nil
}

// recheckedSQL is rechecked in SQL: the claim time of a run waiting for a
// full key.
const recheckedSQL = "CASE WHEN recheck_at IS NULL OR wake_at IS NULL THEN NULL WHEN recheck_at > wake_at THEN recheck_at ELSE wake_at END"

// claimSQL is the claim_at of a run row from its columns: wake_at while
// nothing holds it back, the rechecked time while it waits for a full key,
// NULL while it is paused, and for a run that endDead ends.
func (s *Store) claimSQL() string {
	return "CASE WHEN paused = 1 OR dead_at IS NOT NULL THEN NULL WHEN " + s.notFull() + " THEN wake_at ELSE " + recheckedSQL + " END"
}

// notFull is the SQL condition that a run is not waiting for a full key,
// for statements over the runs table.
func (s *Store) notFull() string {
	return "(blocked IS NULL OR NOT EXISTS (SELECT 1 FROM " + s.name(tblLimits) + " l WHERE l.key_hash = blocked AND l.no_limit = 0 AND l.held + outside >= l.max_runs))"
}

// full reports whether a key has no free slot: a cap is stored, it is not
// "no limit", and the slots held here plus outside holders reach it.
func (x *sqlTx) full(hash string, outside int64) (bool, error) {
	s := x.s
	var maxRuns, noLimit, held int64
	err := x.tx.QueryRowContext(x.ctx, s.sql("SELECT max_runs, no_limit, held FROM "+s.name(tblLimits)+" WHERE key_hash = ?"), hash).Scan(&maxRuns, &noLimit, &held)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return false, nil
	case err != nil:
		return false, err
	}
	return noLimit == 0 && held+outside >= maxRuns, nil
}

// strings runs a query of one text column.
func (x *sqlTx) strings(q string, args ...any) ([]string, error) {
	rows, err := x.tx.QueryContext(x.ctx, x.s.sql(q), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

// Admit implements engine.Limiter: all of the run's keys or none, in one
// transaction under its lease. A refused run is given back queued in the
// same transaction: its lease ends and no try is counted, and it ends there
// when it was asked to cancel.
func (b *Backend) Admit(ctx context.Context, a engine.Admission) (ok bool, cs []journal.Change, err error) {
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
func (x *sqlTx) admit(a engine.Admission) (bool, error) {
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
		c := limitCap{max: engine.Max(k.Max), byCode: true}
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
	s := x.s
	taken := map[string]bool{}
	for i := range keys {
		h := rows[i].hash
		if named[h].held || taken[h] { // a key named twice takes one slot
			continue
		}
		taken[h] = true
		if _, err := x.tx.ExecContext(x.ctx, s.sql("UPDATE "+s.name(tblLimits)+" SET held = held + 1 WHERE key_hash = ?"), h); err != nil {
			return false, err
		}
		if _, err := x.tx.ExecContext(x.ctx, s.sql("UPDATE "+s.name(tblRunLimits)+" SET held = 1 WHERE run = ? AND key_hash = ?"), string(a.Run), h); err != nil {
			return false, err
		}
		m.holds++
		x.wake[h] = true // the slot taken may fill the key: its waiting runs leave the claim index
	}
	return true, nil
}

// setAside marks the runs due beside the refused one, run, that name the full
// key hash as waiting for it, as run is: a claim passes over them, and a free
// slot wakes them in their order. Else a claim would take each of them, and have
// each refused, before it got to a run of another key (design 6.8). Beside means
// the same queue, needs, flow and priority: that is where the next claim looks,
// and it is read from the claim index, so a refusal costs the same however many
// runs wait for the key already. A run that holds a slot is left to its own
// admission (giveWay), one that waits for another key may be the one that key
// woke, and one that is not due yet must not take a wake.
func (x *sqlTx) setAside(run journal.RunID, hash string, m *rowMeta) error {
	now, err := x.now()
	if err != nil {
		return err
	}
	s := x.s
	t := s.name(tblRuns)
	st := x.runs[run]
	beside := "queue = ? AND needs = ? AND flow = ? AND rank = ?"
	part := []any{m.queue, needsOf(st), st.Flow, -m.priority}
	pins, err := x.distinctInt("pin", beside, part)
	if err != nil {
		return err
	}
	var recheck any
	claim, args := "NULL", []any{hash}
	if m.recheck != 0 {
		recheck, claim = m.recheck, "CASE WHEN wake_at > ? THEN wake_at ELSE CAST(? AS BIGINT) END"
		args = append(args, m.recheck, m.recheck)
	}
	args = append(append(args, recheck, m.outside), part...)
	of := ""
	if s.pg() { // the marked rows alone: another claim may want the rest
		of = " FOR UPDATE OF r SKIP LOCKED"
	}
	q := s.sql("UPDATE " + t + " SET blocked = ?, claim_at = " + claim + ", recheck_at = ?, outside = ? WHERE id IN (SELECT r.id FROM" +
		" (SELECT id FROM " + t + " WHERE " + beside + " AND pin = ? AND claim_at <= ? ORDER BY claim_at, id LIMIT ?) d" +
		" JOIN " + s.name(tblRunLimits) + " l ON l.run = d.id AND l.key_hash = ? AND l.live = 1 AND l.held = 0 JOIN " + t + " r ON r.id = d.id" +
		" WHERE r.status = 'queued' AND (r.blocked IS NULL OR r.blocked = ?) AND r.holds = 0 AND r.claim_at <= ?" + of + ")")
	for _, pin := range pins {
		if _, err := x.tx.ExecContext(x.ctx, q, append(slices.Clone(args), pin, nanos(now), setAsideMax, hash, hash, nanos(now))...); err != nil {
			return err
		}
	}
	return nil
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
		if reservedKey(l.key.Key) && !slices.ContainsFunc(out, func(k journal.LimitKey) bool { return k.Key == l.key.Key }) {
			reserved = append(reserved, l.key)
		}
	}
	sort.Slice(reserved, func(i, j int) bool { return reserved[i].Key < reserved[j].Key })
	return append(out, reserved...)
}

func reservedKey(k string) bool { return strings.HasPrefix(k, "~") }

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
		r, err := x.lockLimit(k.Key, limitCap{max: engine.Max(k.Max), byCode: true}, true)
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

// holdingSQL counts the runs that hold a key's slot or are queued or
// running under it; the live index keeps the key's ended runs out of the
// scan.
func holdingSQL(s *Store) string {
	return "SELECT COUNT(*) FROM " + s.name(tblRunLimits) + " l JOIN " + s.name(tblRuns) + " r ON r.id = l.run" +
		" WHERE l.key_hash = ? AND l.live = 1 AND r.status NOT IN ('done', 'cancelled', 'failed', 'changed') AND (l.held = 1 OR r.status IN ('queued', 'running'))"
}

// Holding implements engine.Limiter: the runs that name the key and are
// queued, running, or waiting with its slot, for SkipWhenFull.
func (b *Backend) Holding(ctx context.Context, key string) (int, engine.Limit, error) {
	s := b.s
	h := hashKey(key)
	var n int
	if err := s.single(ctx, laneWork, func(ctx context.Context, q pooled) error {
		return q.QueryRowContext(ctx, s.sql(holdingSQL(s)), h).Scan(&n)
	}); err != nil {
		return 0, engine.Limit{}, err
	}
	var maxRuns, none int64
	err := s.single(ctx, laneWork, func(ctx context.Context, q pooled) error {
		return q.QueryRowContext(ctx, s.sql("SELECT max_runs, no_limit FROM "+s.name(tblLimits)+" WHERE key_hash = ?"), h).Scan(&maxRuns, &none)
	})
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return n, engine.Limit{}, nil // no cap stored yet: the engine judges by the LimitBy maximum
	case err == nil && none == 1:
		return n, engine.NoLimit, nil
	case err != nil:
		return 0, engine.Limit{}, err
	}
	return n, engine.Max(int(maxRuns)), nil
}
