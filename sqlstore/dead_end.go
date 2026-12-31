package sqlstore

import (
	"context"
	"log/slog"
	"math"
	"time"

	"github.com/ubgo/workflow/journal"
)

const (
	// deadMax is how many dead workers' cancelled runs one claim takes on.
	deadMax = 16
	// deadPart is how many runs below such a one a transaction cancels.
	deadPart = 200
	// deadBudget is how long one claim works on them: no part begins later,
	// but after one that saved nothing.
	deadBudget = time.Second
	// deadWait is how long one of those writes waits for a row another write
	// holds, on Postgres.
	deadWait = "250ms"
	// heldDown is the dead_at of a run below a dead one while the runs below it
	// are cancelled before it: a time that never comes.
	heldDown = math.MaxInt64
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
		if err := x.leaveOffers(ids); err != nil {
			return err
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
			s.log.LogAttrs(ctx, slog.LevelWarn, "sqlstore: a cancelled run whose worker died cannot be ended yet", slog.String("run", id), slog.String("error", err.Error()))
		} else if !done {
			left = append(left, id)
		}
	}
	if len(left) > 0 {
		if err := s.inTxLane(whole, laneClaim, func(_ context.Context, x *sqlTx) error {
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

// leaveOffers passes on the slots these dead runs were taken for: they are ended,
// never admitted, and their end may fail for long.
func (x *sqlTx) leaveOffers(ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	r, in := x.s.name(tblRuns), " WHERE id IN ("+marks(len(ids))+") AND woken IS NOT NULL"
	keys, err := x.strings("SELECT DISTINCT woken FROM "+r+in, stringArgs(ids)...)
	if err != nil || len(keys) == 0 {
		return err
	}
	for _, k := range keys {
		x.freed(k)
	}
	_, err = x.tx.ExecContext(x.ctx, x.s.sql("UPDATE "+r+" SET woken = NULL"+in), stringArgs(ids)...)
	return err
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
