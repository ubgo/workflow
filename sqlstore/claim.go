package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// A claim costs the same whatever the table's size.
//
//  1. A claim reads one index: queue, needs, flow, rank, pin, claim_at. claim_at is
//     NULL for a run that has ended, is paused, waits for a slot or has no time of its
//     own (claimtime.go), and the index leaves those out: they cost a claim nothing.
//  2. It walks the index a part at a time: the queues, needs values, flows and ranks
//     it serves, one probe for each. What this worker does not serve is never read, nor
//     are the ranks after enough runs were found. A flow with a rank for each run costs
//     more: a claim that finds little asks for each rank of a delayed or running run.
//  3. In each part it reads the due runs of the pins a body here runs, one range
//     each, never more than it could take. Running, delayed and ended runs lie
//     outside those ranges.
//  4. The ranges are merged by rank, due time and id, and the first ones locked,
//     past those another claim has.

// claimSlack is how many more candidates than asked a claim reads, for the few
// it may pass over (a key it does not hold) or another claim has. When they are
// not enough it reads again, four times as many, claimReads times in all.
const (
	claimSlack = 8
	claimReads = 4
)

// claimMax bounds the runs of one claim, whatever Max asks. Every lease counts from
// the claim's start, and the runs are leased one by one: with thousands of them the
// first leases could be over before the first pass starts. The engine claims again
// at once while a claim finds work and slots are free.
const claimMax = 100

// Claim implements backend.Backend. It records the node, finishes what writes that
// died left behind, also when Max is 0, and then leases up to Max due runs, 100 at
// most, until the database's now plus the lease. Two claims never
// wait for each other. Changes are the runs of dead workers it ended.
func (b *Backend) Claim(ctx context.Context, req backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
	flows, err := b.serveAll(ctx, req)
	if err != nil {
		return nil, nil, err
	}
	req.Flows = flows
	begun := time.Now()
	ended, err := b.finishOthers(ctx)
	if err != nil {
		return nil, nil, err
	}
	// The engine counts the leases of this claim from its start.
	took := time.Since(begun)
	if req.Max <= 0 || len(req.Flows) == 0 {
		return nil, ended, nil
	}
	if took > max(2*deadBudget, req.Lease/4) {
		err := fmt.Errorf("sqlstore: a claim took no run, since too much of the lease was over when it came to them (%v of %v); the next claim tries again",
			took.Round(time.Millisecond), req.Lease)
		if len(ended) == 0 { // never silent: an empty answer says that no run is due
			return nil, nil, err
		}
		b.s.log.LogAttrs(ctx, slog.LevelWarn, "sqlstore: a claim ended the runs of dead workers and took none",
			slog.String("error", err.Error()))
		return nil, ended, nil
	}
	req.Max = min(req.Max, claimMax)
	var out []backend.Claimed
	err = b.s.inTxLane(ctx, laneClaim, func(x *sqlTx) error {
		out = nil
		now, err := x.now()
		if err != nil {
			return err
		}
		out, err = b.takeDue(x, req, now)
		return err
	})
	if err != nil {
		if len(ended) > 0 { // committed already: told now
			b.s.log.LogAttrs(ctx, slog.LevelWarn, "sqlstore: a claim ended the runs of dead workers and took none",
				slog.String("error", err.Error()))
			return nil, ended, nil
		}
		return nil, nil, err
	}
	return out, ended, nil
}

// takeDue takes up to req.Max due runs. It locks no more than it still needs: a run
// it locked and did not take would be hidden from the other workers, which then
// find nothing and sleep until their next poll beside due runs.
func (b *Backend) takeDue(x *sqlTx, req backend.ClaimRequest, now time.Time) (out []backend.Claimed, err error) {
	seen := map[workflow.RunID]bool{}
	x.together = x.s.pg()
	n := req.Max + claimSlack
	for range claimReads {
		ids, err := x.candidates(req, now, n)
		if err != nil {
			return nil, err
		}
		last := len(ids) < n // no other run is due
		for len(out) < req.Max {
			ids = slices.DeleteFunc(ids, func(id workflow.RunID) bool { return seen[id] })
			mine, err := x.lockDue(ids, now, req.Max-len(out))
			if err != nil {
				return nil, err
			}
			if len(mine) == 0 {
				break
			}
			for _, id := range mine {
				seen[id] = true
				c, ok, err := b.leaseRun(x, id, req, now)
				if err != nil {
					return nil, err
				}
				if ok {
					out = append(out, c)
				}
			}
		}
		if last || len(out) == req.Max {
			break
		}
		n *= 4
	}
	return out, nil
}

// lockDue locks the first n of ids, in their order, that are still due and that no
// other transaction has, and reads their rows and records ahead for leaseRun: two
// statements however many they are.
func (x *sqlTx) lockDue(ids []workflow.RunID, now time.Time, n int) ([]workflow.RunID, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	args := padded(ids)
	q := "SELECT " + lockCols + ` FROM {runs}
	WHERE id IN (` + marks(len(args)) + `) AND claim_at <= ?
	ORDER BY rank, claim_at, id
	LIMIT ?` + x.s.skipLocked()
	rows, err := x.queryRows(q, append(args, nanos(now), n)...)
	if err != nil {
		return nil, err
	}
	return x.readAhead(rows)
}

// holdsNeeds reports whether a worker opens runs whose needs column is needs
// (needsOf): it has what each line names. This is the one rule for the needs a
// claim reads runs of (eachPart) and for a run it locked (leaseRun). With two, a
// run that passed the first and not the second would be locked at every claim and
// never taken.
func holdsNeeds(holds func(need string) bool, needs string) bool {
	return needs == "" || backend.Opens(holds, strings.Split(needs, "\n"))
}

// leaseRun leases a run this transaction locked to the claiming worker, by the
// journal's Begin rule; false when it is passed over. A run whose dead worker left
// a cancel request does not come here: endDead ends it.
func (b *Backend) leaseRun(x *sqlTx, id workflow.RunID, req backend.ClaimRequest,
	now time.Time) (c backend.Claimed, ok bool, err error) {
	st, err := x.Run(id)
	var bad *unreadableError
	if errors.As(err, &bad) {
		return backend.Claimed{}, false, b.passOver(x, bad, now)
	}
	if err != nil || st == nil || !holdsNeeds(req.Holds, needsOf(st)) {
		return backend.Claimed{}, false, err
	}
	m := x.rows[id]
	if held, err := x.heldElsewhere(m.woken); err != nil || held {
		return backend.Claimed{}, false, err // a later claim takes it
	}
	f := req.Flows[st.Flow]
	body, ok := f.Body(st.Pin)
	if !ok {
		return backend.Claimed{}, false, nil
	}
	if err := x.parentReads(st); errors.As(err, &bad) {
		x.forget(id)
		return backend.Claimed{}, false, b.passOver(x, &unreadableError{run: id, err: bad}, now)
	} else if err != nil {
		return backend.Claimed{}, false, err
	}
	up := 0
	for _, v := range f.Versions {
		if v.Version == body {
			up = v.UpgradeFrom
		}
	}
	bg, err := b.s.rules.Begin(x.ctx, journal.BeginRequest{Run: st.Run, Flow: st.Flow, Version: body, UpgradeFrom: up, Input: st.StartInput,
		InputFP: st.StartFP, Dry: st.Dry, Now: now})
	if err != nil || bg.Lease == (journal.Lease{}) { // refused
		return backend.Claimed{}, false, err
	}
	x.passWake(m) // a dead worker's: a run that kills each worker keeps no slot from the others
	// A waiter claimed because it was offered a slot; one that only asks again at
	// its recheck time took no offer.
	if m.blocked != "" && (m.recheck == 0 || m.claimAt < m.recheck) {
		m.woken = m.blocked
	}
	m.unblock()
	m.leaseUntil = nanos(now.Add(req.Lease))
	m.holder = req.Node
	m.taken = true // its admission passes the wake on (woken)
	return backend.Claimed{Row: rowOf(st, m), Lease: bg.Lease, Body: body, Begun: bg, NoLimits: !m.named}, true, nil
}

// parentReads asks, for a run whose last worker did not save how it ended, whether its
// parent's row can be read: an unreadableError when not. The end of a child changes its
// parent, so with such a parent no worker can save it, and each claim would run a
// finished body once more. A run that is claimed for the first time is not asked about: that
// would be one more read for every child. The read takes no lock.
func (x *sqlTx) parentReads(st *journal.RunState) error {
	if st.Status != journal.RunRunning || st.Parent == nil {
		return nil
	}
	up := st.Parent.Run
	blob, m, recs, err := x.peek(up)
	if err != nil || m == nil { // nil: it is gone, and the child ends without it
		return err
	}
	if _, err := join(blob, recs); err != nil {
		return &unreadableError{run: up, err: err}
	}
	return nil
}

// heldElsewhere locks the row of a limit key, and reports whether another transaction
// has it. A claim that passes on the offer of a dead worker's run asks before it does:
// an app's transaction with a SkipWhenFull start may hold the row for as long as the
// app likes, and a claim that waited for it would keep the runs of every other key
// waiting. No key ("") and a key without a row are held by nobody.
//
// It takes the rows in the order of the runs, not of the hashes as every other write
// does. That is safe while a claim notes no limit key it did not ask for here: its save
// then finds each one locked already, and waits for none.
func (x *sqlTx) heldElsewhere(hash string) (bool, error) {
	if hash == "" || !x.s.pg() {
		return false, nil
	}
	got, err := x.strings("SELECT key_hash FROM {limits} WHERE key_hash = ?"+x.s.skipLocked(), hash)
	if err != nil || len(got) == 1 {
		return false, err
	}
	var there bool
	err = x.queryRow("SELECT EXISTS (SELECT 1 FROM {limits} WHERE key_hash = ?)", hash).Scan(&there)
	return there, err
}

// passOverFor is how far a claim moves the claim time of a row it cannot
// read: long enough that the row leaves the head of the queue, short
// enough that a release which reads it claims it soon after it is deployed.
const passOverFor = time.Minute

// unreadableError is a run row whose saved state or records do not decode: a newer
// release wrote it, or it is damaged. It is no error of the driver, so a claim
// passes over the row instead of failing.
type unreadableError struct {
	run journal.RunID
	err error
}

func (e *unreadableError) Error() string {
	return "sqlstore: run " + string(e.run) + " cannot be read: " + e.err.Error()
}

func (e *unreadableError) Unwrap() error { return e.err }

// As makes it a *backend.DamagedError for a caller that looks for one, so that a
// call about one run tells of a bad row as a list does.
func (e *unreadableError) As(target any) bool {
	t, ok := target.(**backend.DamagedError)
	if ok {
		*t = &backend.DamagedError{Names: []string{string(e.run)}, Err: e}
	}
	return ok
}

// passOver moves the claim time of a row it cannot read passOverFor past now, and
// logs it: the row stays in the queue, and the claims behind it go on. It also takes
// the run off the limit key it waited for or was offered. Nothing else is written,
// since the row, or one it needs, cannot be read. x must not track the run (forget): its
// save would write the old claim time again.
func (b *Backend) passOver(x *sqlTx, bad *unreadableError, now time.Time) error {
	s := b.s
	var key, woken sql.NullString
	if err := x.queryRow("SELECT blocked, woken FROM {runs} WHERE id = ?", string(bad.run)).Scan(&key, &woken); err != nil {
		return err
	}
	for _, k := range []string{key.String, woken.String} {
		if held, err := x.heldElsewhere(k); err != nil || held {
			return err // a later claim passes over it
		}
	}
	if key.Valid { // it leaves the key's waiters, and the next one gets its offer
		x.limits.changed(key.String)
	}
	if woken.Valid { // a worker that died had taken it for a slot
		x.limits.changed(woken.String)
	}
	const q = `UPDATE {runs}
	SET claim_at = ?, blocked = NULL, woken = NULL, recheck_at = NULL
	WHERE id = ? AND claim_at IS NOT NULL`
	if _, err := x.exec(q, nanos(now.Add(passOverFor)), string(bad.run)); err != nil {
		return err
	}
	s.log.LogAttrs(x.ctx, slog.LevelWarn, "sqlstore: a claim passed over a run it cannot read",
		slog.String("run", string(bad.run)), slog.String("error", bad.err.Error()))
	return nil
}
