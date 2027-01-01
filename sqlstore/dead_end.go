package sqlstore

import (
	"context"
	"log/slog"
	"math"
	"time"

	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/internal/dbx"
)

const (
	// deadMax is how many dead workers' cancelled runs one claim takes on.
	deadMax = 16
	// deadPart is how many runs below such a one a transaction cancels.
	deadPart = 200
	// deadBudget is how long one claim works on them. When it is spent no part
	// begins, unless the part before it saved nothing: then the next claim would
	// begin where this one did. The walk of a large family, and the writes that hold its
	// runs down, one for each depth, are not stopped by it: only the ctx ends those.
	deadBudget = time.Second
	// deadWait is how long one of those writes waits for a row or a pause lock another write
	// holds, on Postgres.
	deadWait = "250ms"
	// heldDown is the dead_at of a run below a dead one, while the runs below it are
	// cancelled first: a time that never comes. The end of that run clears it, and so
	// does a new attempt of it as a child (childAgain).
	heldDown = math.MaxInt64 // no time in a column is this high (dbx.Nanos)
)

// finishOthers does what is left of writes that died, whatever the claiming worker
// serves: it wakes the limit keys a write left asleep (finishWakes), and ends the
// runs asked to cancel whose worker died (endDead), whose changes it answers. Most
// claims find neither: one read of two indexes. The time it asks by runs behind the
// database's, so a run may be found a claim late, never early.
func (b *Backend) finishOthers(ctx context.Context) ([]journal.Change, error) {
	s := b.s
	if err := s.syncClock(ctx, laneClaim); err != nil {
		return nil, err
	}
	var wakes, dead int
	err := s.single(ctx, laneClaim, func(ctx context.Context, q dbx.Conn) error {
		return q.QueryRowContext(ctx, s.sql(`SELECT
	(SELECT COUNT(*) FROM (SELECT 1 FROM {limits} WHERE rewake = 1 LIMIT 1) w),
	(SELECT COUNT(*) FROM (SELECT 1 FROM {runs} WHERE dead_at <= ? ORDER BY dead_at LIMIT 1) d)`), nanos(s.clock.now())).Scan(&wakes, &dead)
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

// How a claim ends the runs of dead workers that were asked to cancel. No claim of
// such a run is needed, and there may never be one: its version may be served by
// nobody, its flow or queue paused. None of it may keep a worker from its own claims.
//
//  1. It takes the runs by moving their dead_at on, so each has one worker at a time.
//     That write waits for no row: not even for that of a limit key.
//  2. It passes on the slots they were taken for, in a write of its own that may fail.
//  3. It ends each as Cancel does (dead_tree.go), for deadBudget in all.
//  4. One that fails is logged, and found again when its new dead_at comes: its row, or
//     that of a limit key, is in other hands, nobody can read it, or the time ran out.
//  5. One it did not get to is set back, for the next claim.

// endDead ends runs that were asked to cancel and whose lease is over, and answers
// the changes. An error is of taking them alone: one that cannot be ended is logged.
func (b *Backend) endDead(ctx context.Context) ([]journal.Change, error) {
	s := b.s
	var ids, offered []string
	err := s.inTxLane(ctx, laneClaim, func(x *sqlTx) error {
		ids, offered = nil, nil // of a try that starts over
		now, err := x.now()
		if err != nil {
			return err
		}
		q := "SELECT id FROM {runs} WHERE dead_at <= ? ORDER BY dead_at, id LIMIT ?" + s.skipLocked()
		if ids, err = x.strings(q, nanos(now), deadMax); err != nil {
			return err
		}
		if len(ids) > 0 {
			q := "SELECT id FROM {runs} WHERE id IN (" + marks(len(ids)) + ") AND woken IS NOT NULL"
			if offered, err = x.strings(q, stringArgs(ids)...); err != nil {
				return err
			}
		}
		return x.lookAgain(ids, now.Add(passOverFor))
	})
	if err != nil {
		return nil, err
	}
	begun, whole := time.Now(), ctx
	spent := func() bool { return time.Since(begun) > deadBudget }
	if end, ok := ctx.Deadline(); ok { // the rest is for the worker's own claim
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Until(end)/2)
		defer cancel()
	}
	b.leaveOffers(ctx, offered)
	var changes []journal.Change
	var left []string // not done, and nothing is wrong with them
	for i, id := range ids {
		if spent() {
			left = append(left, ids[i:]...)
			break
		}
		f := &deadFamily{b: b, root: journal.RunID(id), other: map[string]bool{}}
		done, err := f.end(ctx, spent)
		changes = append(changes, f.changes...)
		if err != nil {
			s.log.LogAttrs(ctx, slog.LevelWarn, "sqlstore: a cancelled run whose worker died cannot be ended yet",
				slog.String("run", id), slog.String("error", err.Error()))
		} else if !done {
			left = append(left, id)
		}
	}
	if len(left) > 0 {
		if err := s.inTxLane(whole, laneClaim, func(x *sqlTx) error {
			now, err := x.now()
			if err != nil {
				return err
			}
			return x.lookAgain(left, now)
		}); err != nil { // they are found again all the same, only later
			s.log.LogAttrs(ctx, slog.LevelWarn, "sqlstore: cancelled runs of dead workers wait longer for their end",
				slog.Int("runs", len(left)), slog.String("error", err.Error()))
		}
	}
	return changes, nil
}

// leaveOffers passes on the slots these dead runs were taken for: they are ended,
// never admitted, and that end may fail for long. The row of such a key may be held for
// long too, by an app's own transaction (StartTx, SettleTx). Then it is only logged, and
// the end of each run passes its slot on.
func (b *Backend) leaveOffers(ctx context.Context, ids []string) {
	if len(ids) == 0 {
		return
	}
	in := " WHERE id IN (" + marks(len(ids)) + ") AND woken IS NOT NULL"
	err := b.s.inTxLane(ctx, laneClaim, func(x *sqlTx) error {
		if err := x.waitLess(); err != nil {
			return err
		}
		keys, err := x.strings("SELECT DISTINCT woken FROM {runs}"+in, stringArgs(ids)...)
		if err != nil {
			return err
		}
		for _, k := range keys {
			x.limits.freed(k)
		}
		_, err = x.exec("UPDATE {runs} SET woken = NULL"+in, stringArgs(ids)...)
		return err
	})
	if err != nil {
		b.s.log.LogAttrs(ctx, slog.LevelWarn, "sqlstore: the limit slots offered to cancelled runs of dead workers are not passed on yet",
			slog.Int("runs", len(ids)), slog.String("error", err.Error()))
	}
}

// lookAgain sets the time from which a claim finds these dead runs.
func (x *sqlTx) lookAgain(ids []string, at time.Time) error {
	if len(ids) == 0 {
		return nil
	}
	if err := x.waitLess(); err != nil {
		return err
	}
	q := "UPDATE {runs} SET dead_at = ? WHERE id IN (" + marks(len(ids)) + ") AND dead_at IS NOT NULL"
	_, err := x.exec(q, append([]any{nanos(at)}, stringArgs(ids)...)...)
	return err
}

// waitLess makes the transaction fail when it has waited deadWait for a row or a pause
// lock. Its next try waits no longer either (Store.again).
// SQLite has no such rows: one writer at a time.
func (x *sqlTx) waitLess() error {
	if !x.s.pg() {
		return nil
	}
	x.hasty = true
	_, err := x.exec("SET LOCAL lock_timeout = '" + deadWait + "'")
	return err
}
