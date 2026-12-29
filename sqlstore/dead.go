package sqlstore

import (
	"context"
	"log/slog"
	"time"

	"github.com/ubgo/workflow/journal"
)

const (
	// deadMax is how many dead workers' cancelled runs one claim takes on.
	deadMax = 16
	// deadPart is how many children of one such run a transaction cancels.
	deadPart = 200
	// deadBudget is how long one claim works on them: no part begins later.
	deadBudget = time.Second
	// deadWait is how long one of those writes waits for a row another write
	// holds, on Postgres.
	deadWait = "250ms"
)

// finishOthers does what is left of writes that died, whatever the claiming
// worker serves: it wakes the limit keys a rolled-back write left asleep
// (finishWakes) and ends the runs that were asked to cancel and whose worker
// died (endDead), whose changes it answers. Most claims find neither: one read
// of two indexes. The time it asks by runs behind the database's, so a run may
// be found a claim late, never early; endDead judges it again.
func (b *Backend) finishOthers(ctx context.Context) ([]journal.Change, error) {
	s := b.s
	if err := s.syncClock(ctx, laneClaim); err != nil {
		return nil, err
	}
	var wakes, dead int
	err := s.single(ctx, laneClaim, func(ctx context.Context, q pooled) error {
		return q.QueryRowContext(ctx, s.sql("SELECT (SELECT COUNT(*) FROM (SELECT 1 FROM "+s.name(tblLimits)+" WHERE rewake = 1 LIMIT 1) w),"+
			" (SELECT COUNT(*) FROM (SELECT 1 FROM "+s.name(tblRuns)+" WHERE dead_at <= ? ORDER BY dead_at LIMIT 1) d)"), nanos(s.clock.now())).Scan(&wakes, &dead)
	})
	if err != nil {
		return nil, err
	}
	if wakes > 0 {
		if err := b.finishWakes(ctx); err != nil {
			return nil, err
		}
	}
	if dead > 0 {
		return b.endDead(ctx)
	}
	return nil, nil
}

// endDead ends runs that were asked to cancel and whose lease is over, each as
// Cancel does. No claim of the run is needed for that, and there may never be
// one: its version may be served by nobody, its flow or queue paused.
//
// None of it may keep a worker from its own claims. The runs are taken first,
// by moving their dead_at on, so each has one worker at a time; one that fails,
// for whatever reason (a row in other hands, one nobody can read, a time that
// ran out), is logged and found again when that time comes. The error is of
// the taking alone.
func (b *Backend) endDead(ctx context.Context) ([]journal.Change, error) {
	s := b.s
	var ids []string
	err := s.inTxLane(ctx, laneClaim, func(_ context.Context, x *sqlTx) error {
		now, err := x.now()
		if err != nil {
			return err
		}
		if ids, err = x.strings("SELECT id FROM "+s.name(tblRuns)+" WHERE dead_at <= ? ORDER BY dead_at, id LIMIT ?"+s.skipLocked(), nanos(now), deadMax); err != nil {
			return err
		}
		return x.lookAgain(ids, now.Add(passOverFor))
	})
	if err != nil {
		return nil, err
	}
	begun := time.Now()
	spent := func() bool { return time.Since(begun) > deadBudget }
	if end, ok := ctx.Deadline(); ok { // the rest is for the worker's own claim
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Until(end)/2)
		defer cancel()
	}
	var changes []journal.Change
	var left []string // not done, and nothing is wrong with them
	for i, id := range ids {
		if spent() {
			left = append(left, ids[i:]...)
			break
		}
		cs, done, err := b.endFamily(ctx, journal.RunID(id), spent)
		changes = append(changes, cs...)
		if err != nil {
			s.log.LogAttrs(ctx, slog.LevelWarn, "sqlstore: a cancelled run whose worker died cannot be ended yet", slog.String("run", id), slog.String("error", err.Error()))
		} else if !done {
			left = append(left, id)
		}
	}
	if len(left) > 0 {
		if err := s.inTxLane(ctx, laneClaim, func(_ context.Context, x *sqlTx) error {
			now, err := x.now()
			if err != nil {
				return err
			}
			return x.lookAgain(left, now)
		}); err != nil { // they are found again all the same, only later
			s.log.LogAttrs(ctx, slog.LevelWarn, "sqlstore: cancelled runs of dead workers wait longer for their end", slog.Int("runs", len(left)), slog.String("error", err.Error()))
		}
	}
	return changes, nil
}

// lookAgain sets the time from which a claim finds these dead runs.
func (x *sqlTx) lookAgain(ids []string, at time.Time) error {
	if len(ids) == 0 {
		return nil
	}
	if err := x.waitLess(); err != nil {
		return err
	}
	args := []any{nanos(at)}
	for _, id := range ids {
		args = append(args, id)
	}
	_, err := x.tx.ExecContext(x.ctx, x.s.sql("UPDATE "+x.s.name(tblRuns)+" SET dead_at = ? WHERE id IN ("+marks(len(ids))+") AND dead_at IS NOT NULL"), args...)
	return err
}

// waitLess makes the transaction fail when it has waited deadWait for a row.
// SQLite has no such rows: one writer at a time.
func (x *sqlTx) waitLess() error {
	if !x.s.pg() {
		return nil
	}
	_, err := x.tx.ExecContext(x.ctx, "SET LOCAL lock_timeout = '"+deadWait+"'")
	return err
}

// endFamily ends one dead run. A wide family goes first, deadPart children at a
// time, each part committed, so a claim that is cut off keeps its progress and
// the next goes on from there. A child is cancelled before its parent has ended
// then, which loses nothing: even a worker that was only slow, and renews now,
// can end the run in no way that keeps these children. done is false when the
// time was spent before the end.
func (b *Backend) endFamily(ctx context.Context, id journal.RunID, spent func() bool) (changes []journal.Change, done bool, err error) {
	s := b.s
	kids, err := b.liveKids(ctx, id, "")
	if err != nil {
		return nil, false, err
	}
	if len(kids) == deadPart {
		v, err := b.View(ctx, id)
		if err != nil {
			return nil, false, err
		}
		stop := map[journal.RunID]journal.ChildLink{} // the children its end cancels
		for _, l := range v.Children {
			if !l.Detached {
				stop[l.Run] = l
			}
		}
		for len(kids) > 0 {
			cs, over, err := b.endPart(ctx, v, kids, stop)
			changes = append(changes, cs...)
			if err != nil || !over {
				return changes, err == nil, err
			}
			if spent() {
				return changes, false, nil
			}
			if kids, err = b.liveKids(ctx, id, kids[len(kids)-1]); err != nil {
				return changes, false, err
			}
		}
	}
	var cs []journal.Change
	err = s.inTxLane(ctx, laneClaim, func(ctx context.Context, x *sqlTx) error {
		cs = nil
		if err := x.waitLess(); err != nil {
			return err
		}
		st, err := x.lockDown(id) // the lock order (design 6.5)
		if err != nil {
			return err
		}
		now, err := x.now()
		if err != nil {
			return err
		}
		if st == nil || !st.CancelAsked || !x.leaseOver(id, now) {
			return nil // it ended, or its worker was only slow
		}
		cs, err = s.Store.Cancel(ctx, id, now, true)
		return err
	})
	if err != nil {
		return changes, false, err
	}
	return append(changes, cs...), true, nil
}

// liveKids are the next deadPart children of a run, by id, that did not end and
// were not asked to.
func (b *Backend) liveKids(ctx context.Context, id journal.RunID, after string) (ids []string, err error) {
	s := b.s
	err = s.single(ctx, laneClaim, func(ctx context.Context, q pooled) error {
		rows, err := q.QueryContext(ctx, s.sql("SELECT id FROM "+s.name(tblRuns)+" WHERE parent = ? AND prune_wait IS NULL AND id > ? AND status NOT IN ('done', 'cancelled')"+
			" AND NOT (status = 'running' AND cancel_asked = 1) AND pruned = 0 ORDER BY prune_wait, id LIMIT ?"), string(id), after, deadPart)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var kid string
			if err := rows.Scan(&kid); err != nil {
				return err
			}
			ids = append(ids, kid)
		}
		return rows.Err()
	})
	return ids, err
}

// endPart cancels these children of a dead run, those that its own end would
// (stop), in one transaction. over is false when the run is dead no more.
func (b *Backend) endPart(ctx context.Context, v journal.View, kids []string, stop map[journal.RunID]journal.ChildLink) (changes []journal.Change, over bool, err error) {
	s := b.s
	var mine []journal.RunID
	var ids []string
	for _, id := range kids {
		if _, ok := stop[journal.RunID(id)]; ok {
			mine, ids = append(mine, journal.RunID(id)), append(ids, id)
		}
	}
	err = s.inTxLane(ctx, laneClaim, func(ctx context.Context, x *sqlTx) error {
		changes, over = nil, false
		if err := x.waitLess(); err != nil {
			return err
		}
		if _, err := x.lockTrees(nil, mine...); err != nil { // the lock order (design 6.5)
			return err
		}
		if err := x.lockIDs("SELECT id FROM "+s.name(tblRuns)+" WHERE id IN (%s) ORDER BY id"+s.forUpdate(), ids); err != nil {
			return err
		}
		now, err := x.now()
		if err != nil {
			return err
		}
		dead, err := x.strings("SELECT id FROM "+s.name(tblRuns)+" WHERE id = ? AND status = 'running' AND cancel_asked = 1 AND lease_until > 0 AND lease_until <= ?", string(v.Run), nanos(now))
		if err != nil || len(dead) == 0 {
			return err
		}
		over = true
		for _, id := range mine {
			st, err := x.Run(id)
			if err != nil {
				return err
			}
			if st == nil || st.Status.Ended() || st.Parent == nil || st.Parent.Run != v.Run {
				continue
			}
			if a, ok := journal.ParseAddress(st.Parent.Address); !ok || a.Instance != v.Instance || a.Key != stop[id].Record {
				continue // a later or an earlier call's: not this end's to cancel
			}
			cs, err := s.Store.Cancel(ctx, id, now, false)
			if err != nil {
				return err
			}
			changes = append(changes, cs...)
		}
		return nil
	})
	if err != nil {
		return nil, false, err
	}
	return changes, over, nil
}
