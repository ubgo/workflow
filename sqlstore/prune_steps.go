package sqlstore

import (
	"context"
	"log/slog"
	"time"

	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// The size of one step of a prune: at most stepRuns runs, and after stepTime, or a tenth
// of the time the call has when that is less, it takes no other. So a step is short on a
// slow line and with long histories too: a call that is cut off loses little, and on SQLite,
// where one write runs at a time, renewals of leases wait no longer than that and one run.
//
// What one run costs has no bound: its records, the ends of its groups (deleteGroups), its
// children (letGoBelow) and the older runs of its key (forgetKey) go in one write with
// it. Such a run is tried alone, and put off when it needs more than a quarter of the time.
const (
	stepRuns = 100
	stepTime = time.Second
	stepRead = 2 * stepRuns // runs of each final status that a step reads: some may have to stay
)

// pruneTime is how long one step may take.
type pruneTime struct {
	step time.Duration // after it, a step begins no other run
	run  time.Duration // a step is cut off then, so one run needs too much; 0: never
}

// timeOf shares out the time that a call has. The least for one run is stepTime: near the
// end of the call a run would else be put off that is not slow at all.
func timeOf(ctx context.Context) pruneTime {
	end, ok := ctx.Deadline()
	if !ok {
		return pruneTime{step: stepTime}
	}
	left := time.Until(end)
	return pruneTime{step: min(stepTime, left/10), run: max(stepTime, left/4)}
}

// pruneStep is one step in a transaction of its own.
type pruneStep struct {
	before time.Time
	n      int    // how many runs it may take
	alone  string // take this run and no other; "": the oldest
	within pruneTime

	first, at string // the first run it tried, and the one it is at
	pruned    int
	marked    bool // it marked runs to wait for others
}

// pruneSome takes some of the oldest final runs, up to n. A run that needs more than its
// time is tried once more alone, and put off when that fails too, with a line in the log: it
// is the oldest, so each later prune would begin with it and lose its time to it again.
// more reports whether another step may find more.
func (b *Backend) pruneSome(ctx context.Context, before time.Time, n int, within pruneTime) (pruned int, more bool, err error) {
	s := &pruneStep{before: before, n: n, within: within}
	cut, err := b.pruneOneStep(ctx, s)
	if !cut {
		return s.pruned, s.pruned > 0 || s.marked, err
	}
	slow := s.at
	if slow != s.first { // the ones before it took some of the time
		s = &pruneStep{before: before, n: 1, alone: slow, within: within}
		if cut, err = b.pruneOneStep(ctx, s); !cut {
			return s.pruned, true, err // also when another write holds it now: those beside it are still there
		}
	}
	b.s.log.LogAttrs(ctx, slog.LevelWarn, "sqlstore: a run is too large to prune in the time of a call and stays for now; prune with more time to delete it",
		slog.String("run", slow), slog.Duration("time", within.run), slog.String("error", err.Error()))
	return 0, true, b.putOffRun(ctx, slow, before.Add(putOffFor))
}

// pruneOneStep runs a step. cut reports that it ran out of its own time while it was at a
// run, and the call has time left.
func (b *Backend) pruneOneStep(ctx context.Context, s *pruneStep) (cut bool, err error) {
	one := ctx
	if s.within.run > 0 {
		var cancel context.CancelFunc
		one, cancel = context.WithTimeout(ctx, s.within.run)
		defer cancel()
	}
	err = b.s.inTx(one, func(x *sqlTx) error { return x.pruneRuns(s) })
	if err != nil {
		s.pruned, s.marked = 0, false // rolled back
	}
	return err != nil && s.at != "" && one.Err() != nil && ctx.Err() == nil, err
}

// putOffRun leaves a final run alone until a prune reaches runs that ended at until, or
// until the run's next write.
func (b *Backend) putOffRun(ctx context.Context, id string, until time.Time) error {
	return b.s.inTx(ctx, func(x *sqlTx) error {
		q := `UPDATE {runs}
			SET prune_wait = ?
			WHERE id IN (SELECT id FROM {runs} WHERE id = ? AND pruned = 0 AND prune_wait IS NULL` + b.s.skipLocked() + `)`
		_, err := x.exec(q, nanos(until), id)
		return err
	})
}

// putOffUnread is putOffRun, in the step that read it, for a run with a number column that
// holds none. The step cannot tell whether its key is kept or its parent is there, and each
// later prune would begin with it.
func (x *sqlTx) putOffUnread(v victim, before time.Time) error {
	x.s.log.LogAttrs(x.ctx, slog.LevelWarn, "sqlstore: a run cannot be pruned until its row is mended",
		slog.String("run", v.id), slog.String("error", v.bad.Error()))
	_, err := x.exec("UPDATE {runs} SET prune_wait = ? WHERE id = ?", nanos(before.Add(putOffFor)), v.id)
	return err
}

// takeUp makes the runs that were put off until before the time ready again, the longest due
// first: up to n of each final status, as a prune of n runs takes no more.
func (b *Backend) takeUp(ctx context.Context, before time.Time, n int) error {
	for _, status := range []journal.RunStatus{journal.RunDone, journal.RunCancelled} {
		for left := n; left > 0; {
			part, took := min(left, stepRead), 0
			err := b.s.inTx(ctx, func(x *sqlTx) (err error) {
				took, err = x.takeUp(status, before, part)
				return err
			})
			if err != nil {
				return err
			}
			if left -= took; took < part {
				break
			}
		}
	}
	return nil
}

// takeUp is one write of Backend.takeUp: it answers how many runs it made ready.
func (x *sqlTx) takeUp(status journal.RunStatus, before time.Time, n int) (int, error) {
	ids, err := x.strings(`SELECT id
		FROM {runs}
		WHERE pruned = 0 AND status = ? AND prune_wait > ? AND prune_wait < ?
		ORDER BY prune_wait, ended_at, id
		LIMIT ?`+x.s.skipLocked(), string(status), waitsForRun, nanos(before), n)
	if err != nil {
		return 0, err
	}
	return len(ids), inChunks(ids, func(in string, args []any) error {
		_, err := x.exec("UPDATE {runs} SET prune_wait = NULL WHERE id IN ("+in+")", args...)
		return err
	})
}

// waitsForRun is the prune_wait of a run that waits for another to be pruned. A greater
// one is the time until which a run is put off: it is too slow to prune, or an undo of it
// began then (journal.RunState.AgesFrom).
const waitsForRun = 1

// noParent is the prune_wait of a run that waits for no other any more. The time until which it
// is put off stays.
const noParent = "CASE WHEN prune_wait = 1 THEN NULL ELSE prune_wait END"

// pruneWhole takes up to N final runs, in steps.
func (b *Backend) pruneWhole(ctx context.Context, req backend.PruneRequest) (pruned int, err error) {
	if err := b.takeUp(ctx, req.Before, req.N); err != nil {
		return 0, err
	}
	within := timeOf(ctx)
	for more := true; more && pruned < req.N; {
		freed, err := b.tellAll(ctx) // the children of pruned parents are free to go
		if err != nil {
			return pruned, err
		}
		n := 0
		n, more, err = b.pruneSome(ctx, req.Before, min(req.N-pruned, stepRuns), within)
		pruned += n
		if err != nil {
			return pruned, err
		}
		more = more || freed
	}
	return pruned, nil
}
