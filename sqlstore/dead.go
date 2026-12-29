package sqlstore

import (
	"context"
	"errors"
	"log/slog"

	"github.com/ubgo/workflow/journal"
)

// deadMax is how many dead workers' cancelled runs one claim ends.
const deadMax = 16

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
	err := s.single(ctx, laneClaim, func() error {
		return s.db.QueryRowContext(s.whole(ctx), s.sql("SELECT (SELECT COUNT(*) FROM (SELECT 1 FROM "+s.name(tblLimits)+" WHERE rewake = 1 LIMIT 1) w),"+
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

// endDead ends up to deadMax runs that were asked to cancel and whose lease
// is over, each as Cancel does, in a transaction of its own. No claim of the
// run is needed for that, and there may never be one: its version may be
// served by nobody, its flow or queue paused. A run another write holds is
// left to it, and one that cannot be read is put off, so neither keeps a
// worker from its own claims.
func (b *Backend) endDead(ctx context.Context) (changes []journal.Change, err error) {
	s := b.s
	var ids []string
	err = s.inTxLane(ctx, laneClaim, func(_ context.Context, x *sqlTx) error {
		now, err := x.now()
		if err != nil {
			return err
		}
		ids, err = x.strings("SELECT id FROM "+s.name(tblRuns)+" WHERE dead_at <= ? ORDER BY dead_at, id LIMIT ?"+s.skipLocked(), nanos(now), deadMax)
		return err
	})
	if err != nil {
		return nil, err
	}
	for _, id := range ids {
		var cs []journal.Change
		err := s.inTxLane(ctx, laneClaim, func(ctx context.Context, x *sqlTx) error {
			cs = nil
			st, err := x.lockDown(journal.RunID(id)) // the lock order (design 6.5)
			if err != nil {
				return err
			}
			now, err := x.now()
			if err != nil {
				return err
			}
			if st == nil || !st.CancelAsked || !x.leaseOver(st.Run, now) {
				return nil // another claim ended it
			}
			cs, err = s.Store.Cancel(ctx, st.Run, now, true)
			return err
		})
		var bad *unreadableError
		if errors.As(err, &bad) {
			err = b.putOff(ctx, id, bad)
			cs = nil
		}
		if err != nil {
			if len(changes) > 0 { // committed already: told now, the rest at the next claim
				return changes, nil
			}
			return nil, err
		}
		changes = append(changes, cs...)
	}
	return changes, nil
}

// putOff moves the time a run that cannot be ended is looked at again.
func (b *Backend) putOff(ctx context.Context, id string, bad *unreadableError) error {
	s := b.s
	s.log.LogAttrs(ctx, slog.LevelWarn, "sqlstore: a cancelled run whose worker died cannot be ended yet", slog.String("run", id), slog.String("error", bad.Error()))
	return s.inTxLane(ctx, laneClaim, func(_ context.Context, x *sqlTx) error {
		now, err := x.now()
		if err != nil {
			return err
		}
		_, err = x.tx.ExecContext(x.ctx, s.sql("UPDATE "+s.name(tblRuns)+" SET dead_at = ? WHERE id = ? AND dead_at IS NOT NULL"), nanos(now.Add(passOverFor)), id)
		return err
	})
}
