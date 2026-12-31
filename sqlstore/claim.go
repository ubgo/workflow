package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// claimSlack is how many more candidates than asked a claim reads, for the few
// it may pass over (a key it does not hold) or another claim has. When they are
// not enough it reads again, four times as many, claimReads times in all.
const (
	claimSlack = 8
	claimReads = 4
)

// claimMax bounds the runs of one claim, whatever Max asks: the lease of
// every run of a claim counts from the claim's start, and the claim leases
// them one by one, so a worker with thousands of free slots on a busy
// database could spend more than the lease before it starts the first pass,
// while other workers already take the runs back. The engine claims again at
// once while a claim finds work and slots are free.
const claimMax = 100

// Claim implements backend.Backend. The node is recorded on each flow's row
// first, in its own write and at most once per quarter of LiveWithin;
// then one transaction reads the due runs from the claim index, locks as many
// as it takes (SKIP LOCKED on Postgres, so two claimers never wait), and
// leases each until the database's now plus the lease. One call takes at most
// claimMax runs. Before that it finishes what writes that died left behind
// (finishOthers), whatever the worker serves and also when Max is 0.
func (b *Backend) Claim(ctx context.Context, req backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
	if err := b.serveAll(ctx, req); err != nil {
		return nil, nil, err
	}
	begun := time.Now()
	ended, err := b.finishOthers(ctx)
	if err != nil {
		return nil, nil, err
	}
	if req.Max <= 0 || len(req.Flows) == 0 || time.Since(begun) > max(2*deadBudget, req.Lease/4) { // the engine counts the leases of this claim from its start
		return nil, ended, nil
	}
	req.Max = min(req.Max, claimMax)
	var out []backend.Claimed
	err = b.s.inTxLane(ctx, laneClaim, func(ctx context.Context, x *sqlTx) error {
		out = nil
		now, err := x.now()
		if err != nil {
			return err
		}
		out, err = b.takeDue(ctx, x, req, now)
		return err
	})
	if err != nil {
		if len(ended) > 0 { // committed already: told now
			b.s.log.LogAttrs(ctx, slog.LevelWarn, "sqlstore: a claim ended the runs of dead workers and took none", slog.String("error", err.Error()))
			return nil, ended, nil
		}
		return nil, nil, err
	}
	return out, ended, nil
}

// takeDue takes up to req.Max due runs. It locks no more than it still needs,
// on Postgres past the ones other claims have: every run it locked and did not
// take would be hidden from the other workers, which then find nothing and sleep
// until their next poll beside due runs.
func (b *Backend) takeDue(ctx context.Context, x *sqlTx, req backend.ClaimRequest, now time.Time) (out []backend.Claimed, err error) {
	seen := map[workflow.RunID]bool{}
	x.together = x.s.pg()
	n := req.Max + claimSlack
	for range claimReads {
		ids, err := b.candidates(x, req, now, n)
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
				c, ok, err := b.leaseRun(ctx, x, id, req, now)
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

// lockDue locks the first n of ids, in their order, that are still due and that
// no other transaction has, and reads their rows and records for take (ahead):
// two statements however many they are. On SQLite, where one transaction writes
// at a time, that is the first n.
func (x *sqlTx) lockDue(ids []workflow.RunID, now time.Time, n int) ([]workflow.RunID, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	s := x.s
	args := padded(ids)
	rows, err := x.tx.QueryContext(x.ctx, s.sql("SELECT id, "+lockCols+" FROM "+s.name(tblRuns)+" WHERE id IN ("+marks(len(args))+") AND claim_at <= ? ORDER BY rank, claim_at, id LIMIT ?"+s.skipLocked()),
		append(args, nanos(now), n)...)
	if err != nil {
		return nil, err
	}
	return x.readAhead(rows)
}

// holdsNeeds reports whether a worker holding have opens runs whose needs
// column is needs (needsOf).
func holdsNeeds(have []string, needs string) bool {
	return needs == "" || backend.Opens(have, strings.Split(needs, "\n"))
}

// leaseRun leases one candidate to the claiming worker, under the journal's
// Begin rule. A run whose dead worker left a cancel request is never a
// candidate: endDead ends it.
func (b *Backend) leaseRun(ctx context.Context, x *sqlTx, id workflow.RunID, req backend.ClaimRequest, now time.Time) (backend.Claimed, bool, error) {
	st, err := x.Run(id)
	var bad *unreadableError
	if errors.As(err, &bad) {
		return backend.Claimed{}, false, b.passOver(x, bad, now)
	}
	if err != nil || st == nil || !backend.Opens(req.Holds, backend.Needs(st.KeyHash, st.NeedsKey)) {
		return backend.Claimed{}, false, err
	}
	f := req.Flows[st.Flow]
	body, ok := f.Body(st.Pin)
	if !ok {
		return backend.Claimed{}, false, nil
	}
	up := 0
	for _, v := range f.Versions {
		if v.Version == body {
			up = v.UpgradeFrom
		}
	}
	bg, err := b.s.rules.Begin(ctx, journal.BeginRequest{Run: st.Run, Flow: st.Flow, Version: body, UpgradeFrom: up, Input: st.StartInput,
		InputFP: st.StartFP, Dry: st.Dry, Now: now})
	if err != nil || bg.Lease == (journal.Lease{}) { // refused
		return backend.Claimed{}, false, err
	}
	m := x.rows[id]
	x.passWake(m) // a dead worker's: a run that kills each worker keeps no slot from the others
	// A waiter claimed because it was offered a slot; one that only asks again at
	// its recheck time took no offer.
	if m.blocked != "" && (m.recheck == 0 || m.claimAt < m.recheck) {
		m.woken = m.blocked
	}
	m.leaseUntil, m.holder, m.blocked, m.recheck, m.outside = nanos(now.Add(req.Lease)), req.Node, "", 0, 0
	m.taken = true // its admission passes the wake on (woken)
	return backend.Claimed{Row: rowOf(st, m), Lease: bg.Lease, Body: body, Begun: bg, NoLimits: !m.named}, true, nil
}

// passOverFor is how far a claim moves the claim time of a row it cannot
// read: long enough that the row leaves the head of the queue, short
// enough that a release which reads it claims it soon after it is deployed.
const passOverFor = time.Minute

// unreadableError is a run row whose saved state or records do not decode:
// written by a newer release, or damaged. It is not a driver error, so a
// claim passes over the row instead of failing (design 6.4).
type unreadableError struct {
	run journal.RunID
	err error
}

func (e *unreadableError) Error() string {
	return "sqlstore: run " + string(e.run) + " cannot be read: " + e.err.Error()
}

func (e *unreadableError) Unwrap() error { return e.err }

// passOver moves an unreadable row's claim time passOverFor past now and
// logs it, so the claims after it are not starved by it. The row stays on
// the queue (its claim time is never cleared); of a run that waited for a
// limit key, or was taken for a slot of one, it also clears that, and nothing else of it is written, since
// nothing else of it was read. The row is not tracked in x,
// so the claim's own save never touches it.
func (b *Backend) passOver(x *sqlTx, bad *unreadableError, now time.Time) error {
	s := b.s
	var key, woken sql.NullString
	if err := x.tx.QueryRowContext(x.ctx, s.sql("SELECT blocked, woken FROM "+s.name(tblRuns)+" WHERE id = ?"), string(bad.run)).Scan(&key, &woken); err != nil {
		return err
	}
	if key.Valid { // woken for a slot it will not take: it leaves the key's line, and the next is woken
		x.wake[key.String] = true
	}
	if woken.Valid { // or a worker that died had taken it for one
		x.wake[woken.String] = true
	}
	q := s.sql("UPDATE " + s.name(tblRuns) + " SET claim_at = ?, blocked = NULL, woken = NULL, recheck_at = NULL WHERE id = ? AND claim_at IS NOT NULL")
	if _, err := x.tx.ExecContext(x.ctx, q, nanos(now.Add(passOverFor)), string(bad.run)); err != nil {
		return err
	}
	s.log.LogAttrs(x.ctx, slog.LevelWarn, "sqlstore: a claim passed over a run it cannot read",
		slog.String("run", string(bad.run)), slog.String("error", bad.err.Error()))
	return nil
}
