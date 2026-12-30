package sqlstore

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"slices"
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
	keys, err := x.strings("SELECT DISTINCT woken FROM "+r+in, anys(ids)...)
	if err != nil || len(keys) == 0 {
		return err
	}
	for _, k := range keys {
		x.freed(k)
	}
	_, err = x.tx.ExecContext(x.ctx, x.s.sql("UPDATE "+r+" SET woken = NULL"+in), anys(ids)...)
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

// deadFamily is the end of one dead run and of what its end cancels.
//
// A small family ends in one transaction. A large one goes first, from its
// deepest runs up, deadPart runs at a time, each part committed: a claim that
// is cut off keeps its progress, and the next goes on from there. Runs are
// cancelled before the ones above them then. That shows nowhere: no claim takes
// the dead run, and the runs between are held down first. It loses nothing
// either: a worker that was only slow, and renews now, can end the run in no
// way that keeps these.
type deadFamily struct {
	b       *Backend
	root    journal.RunID
	other   map[string]bool // linked, but started by another call since: not this end's to cancel
	changes []journal.Change
	asked   int // runs a part cancelled, or asked to stop
}

// deadTree is what a walk without locks found below a dead run: the runs its
// end cancels, by their depth from 1 on. Depth 0 is the dead run.
type deadTree struct {
	levels map[int][]string
	above  map[int][]string    // the runs of a depth that have children in the next one
	free   map[int][]string    // those of above that no claim held down yet
	from   map[string]deadCall // by child
	total  int
	cut    bool // it left some for the next walk
}

// deadCall is the run whose end cancels a child, and what its links say of it.
type deadCall struct {
	run      journal.RunID
	instance string
	records  []string
}

// started reports whether the child's current attempt is of this call, as the
// journal asks before it cancels a child.
func (c deadCall) started(st *journal.RunState) bool {
	if st.Parent == nil || st.Parent.Run != c.run {
		return false
	}
	a, ok := journal.ParseAddress(st.Parent.Address)
	return ok && a.Instance == c.instance && slices.Contains(c.records, a.Key)
}

// end ends the family; done is false when the time was spent before.
func (f *deadFamily) end(ctx context.Context, spent func() bool) (done bool, err error) {
	for {
		t, err := f.walk(ctx)
		if err != nil || t == nil {
			return err == nil, err
		}
		if t.total <= deadPart && !t.cut {
			return f.endAll(ctx, t)
		}
		if err := f.holdDown(ctx, t); err != nil {
			return false, err
		}
		before := f.asked + len(f.other)
		for d := len(t.levels) - 1; d >= 1; d-- {
			for ids := range slices.Chunk(t.levels[d], deadPart) {
				asked := f.asked
				if dead, err := f.endPart(ctx, t, ids); err != nil || !dead {
					return err == nil, err
				}
				if spent() && f.asked > asked { // a part that only passed over runs saved nothing: the next claim would begin with it again
					return false, nil
				}
			}
		}
		if f.asked+len(f.other) == before {
			return false, errors.New("sqlstore: the runs below it change while they are cancelled")
		}
	}
}

// children are the runs a cancel of st goes on to (live), and the rest of its
// links that are not detached: ended, or running with a cancel asked, which
// stop by themselves.
func (f *deadFamily) children(x *sqlTx, st *journal.RunState) (live, rest []string, err error) {
	var ids []string
	for _, l := range st.Children {
		if !l.Detached {
			ids = append(ids, string(l.Run))
		}
	}
	slices.Sort(ids)
	ids = slices.Compact(ids)
	for part := range slices.Chunk(ids, lockChunk) {
		got, err := x.strings("SELECT id FROM "+x.s.name(tblRuns)+" WHERE id IN ("+marks(len(part))+") AND status NOT IN ('done', 'cancelled')"+
			" AND NOT (status = 'running' AND cancel_asked = 1) AND pruned = 0", anys(part)...)
		if err != nil {
			return nil, nil, err
		}
		live = append(live, got...)
	}
	live = slices.DeleteFunc(live, func(id string) bool { return f.other[id] })
	slices.Sort(live)
	for _, id := range ids {
		if _, ok := slices.BinarySearch(live, id); !ok {
			rest = append(rest, id)
		}
	}
	return live, rest, nil
}

// walk reads the family a level at a time; nil when the dead run ended. It goes
// on below at most deadPart runs of a level, the rest wait for the next walk.
func (f *deadFamily) walk(ctx context.Context) (t *deadTree, err error) {
	err = f.b.s.read(ctx, laneClaim, func(_ context.Context, x *sqlTx) error {
		st, err := x.Run(f.root)
		if err != nil || st == nil || st.Status.Ended() {
			return err
		}
		t = &deadTree{levels: map[int][]string{0: {string(f.root)}}, above: map[int][]string{}, free: map[int][]string{}, from: map[string]deadCall{}}
		down := []*journal.RunState{st}
		for d := 0; len(down) > 0; d++ {
			var ids []string
			for _, p := range down {
				live, _, err := f.children(x, p)
				if err != nil {
					return err
				}
				if len(live) == 0 {
					continue
				}
				t.above[d] = append(t.above[d], string(p.Run))
				if x.rows[p.Run].deadAt != heldDown {
					t.free[d] = append(t.free[d], string(p.Run))
				}
				ids = append(ids, live...)
				for _, l := range p.Children {
					c := t.from[string(l.Run)]
					c.run, c.instance, c.records = p.Run, p.Instance, append(c.records, l.Record)
					t.from[string(l.Run)] = c
				}
			}
			if len(ids) == 0 {
				return nil
			}
			var deeper []string
			for part := range slices.Chunk(ids, lockChunk) {
				got, err := x.strings("SELECT r.id FROM "+x.s.name(tblRuns)+" r WHERE r.id IN ("+marks(len(part))+") AND r.status <> 'running'"+
					" AND EXISTS (SELECT 1 FROM "+x.s.name(tblRuns)+" k WHERE k.parent = r.id AND k.status NOT IN ('done', 'cancelled') AND k.pruned = 0)", anys(part)...)
				if err != nil {
					return err
				}
				deeper = append(deeper, got...)
			}
			down = nil
			leave := map[string]bool{}
			for i, id := range deeper {
				if i >= deadPart {
					leave[id], t.cut = true, true
					continue
				}
				st, err := x.Run(journal.RunID(id))
				if err != nil {
					return err
				}
				if st == nil || !t.from[id].started(st) {
					leave[id], f.other[id] = true, true
					continue
				}
				down = append(down, st)
			}
			t.levels[d+1] = slices.DeleteFunc(ids, func(id string) bool { return leave[id] })
			t.total += len(t.levels[d+1])
		}
		return nil
	})
	return t, err
}

// endAll ends a small family at once. done is false when a child was started
// since the walk.
func (f *deadFamily) endAll(ctx context.Context, t *deadTree) (done bool, err error) {
	s := f.b.s
	var cs []journal.Change
	err = s.inTxLane(ctx, laneClaim, func(ctx context.Context, x *sqlTx) error {
		cs, done = nil, false
		if err := x.waitLess(); err != nil {
			return err
		}
		if err := x.lockLevels(t.levels, t.above); err != nil { // the lock order (design 6.5)
			return err
		}
		st, err := x.Run(f.root)
		if err != nil {
			return err
		}
		now, err := x.now()
		if err != nil {
			return err
		}
		if st == nil || !st.CancelAsked || !x.leaseOver(f.root, now) {
			done = true // it ended, or its worker was only slow
			return nil
		}
		locked := map[string]bool{}
		for _, ids := range t.levels {
			for _, id := range ids {
				locked[id] = true
			}
		}
		for _, ids := range t.levels {
			for _, id := range ids {
				if ok, err := f.passEnded(x, journal.RunID(id), locked); err != nil || !ok {
					return err
				}
			}
		}
		done = true
		cs, err = s.Store.Cancel(ctx, f.root, now, true)
		return err
	})
	if err != nil {
		return false, err
	}
	f.changes = append(f.changes, cs...)
	return done, nil
}

// passEnded makes the cancel of a run pass over the children it has nothing to
// do with, without reading each. It answers false when one it goes on to is not
// among locked. A running child is only asked to stop, which reaches no further.
func (f *deadFamily) passEnded(x *sqlTx, id journal.RunID, locked map[string]bool) (bool, error) {
	st, err := x.Run(id)
	if err != nil || st == nil || st.Status == journal.RunRunning && id != f.root {
		return err == nil, err
	}
	live, rest, err := f.children(x, st)
	if err != nil {
		return false, err
	}
	for _, kid := range live {
		if !locked[kid] {
			return false, nil
		}
	}
	if x.skip == nil {
		x.skip = map[journal.RunID]bool{}
	}
	for _, kid := range rest {
		x.skip[journal.RunID(kid)] = true
	}
	return true, nil
}

// holdDown keeps claims from the runs between the dead one and those cancelled
// before them: one whose children are cancelled is due, and would go on with
// code that a cancel from above never lets run. From the top down, so none is
// taken below one that is held. A run a worker has is asked to stop instead.
func (f *deadFamily) holdDown(ctx context.Context, t *deadTree) error {
	s := f.b.s
	r := s.name(tblRuns)
	for d := 1; d < len(t.levels); d++ {
		for part := range slices.Chunk(t.free[d], lockChunk) {
			err := s.inTxLane(ctx, laneClaim, func(_ context.Context, x *sqlTx) error {
				if err := x.waitLess(); err != nil {
					return err
				}
				if err := x.lockIDs("SELECT id FROM "+r+" WHERE id IN (%s) ORDER BY id"+x.forUpdate(), part); err != nil {
					return err
				}
				if dead, err := f.dead(x); err != nil || !dead {
					return err
				}
				_, err := x.tx.ExecContext(x.ctx, s.sql("UPDATE "+r+" SET dead_at = ?, claim_at = NULL, wake_at = NULL WHERE id IN ("+marks(len(part))+") AND status NOT IN ('running', 'done', 'cancelled') AND pruned = 0"),
					append([]any{int64(heldDown)}, anys(part)...)...)
				return err
			})
			if err != nil {
				return err
			}
		}
	}
	return nil
}

// dead reports whether the family's run is still one a claim ends.
func (f *deadFamily) dead(x *sqlTx) (bool, error) {
	now, err := x.now()
	if err != nil {
		return false, err
	}
	ids, err := x.strings("SELECT id FROM "+x.s.name(tblRuns)+" WHERE id = ? AND status = 'running' AND cancel_asked = 1 AND lease_until > 0 AND lease_until <= ?", string(f.root), nanos(now))
	return len(ids) == 1, err
}

// endPart cancels runs of one depth, in one transaction, but those that have
// live children of their own or whose parent is not held down: the next walk
// finds them. dead is false when the family's run is dead no more.
func (f *deadFamily) endPart(ctx context.Context, t *deadTree, ids []string) (dead bool, err error) {
	s := f.b.s
	r := s.name(tblRuns)
	var above []string
	for _, id := range ids {
		above = append(above, string(t.from[id].run))
	}
	slices.Sort(above)
	above = slices.Compact(above)
	var changes []journal.Change
	var other []string
	asked := 0
	err = s.inTxLane(ctx, laneClaim, func(ctx context.Context, x *sqlTx) error {
		changes, other, asked, dead = nil, nil, 0, false
		if err := x.waitLess(); err != nil {
			return err
		}
		if err := x.lockLevels(map[int][]string{0: above, 1: ids}, map[int][]string{0: above}); err != nil { // the lock order (design 6.5)
			return err
		}
		if s.pg() {
			if err := x.lockIDs("SELECT id FROM "+r+" WHERE id IN (%s) ORDER BY id"+s.forUpdate(), above); err != nil {
				return err
			}
		}
		if dead, err = f.dead(x); err != nil || !dead {
			return err
		}
		held, err := x.strings("SELECT id FROM "+r+" WHERE id IN ("+marks(len(above))+") AND (id = ? OR dead_at = ?)", append(anys(above), string(f.root), int64(heldDown))...)
		if err != nil {
			return err
		}
		now, err := x.now()
		if err != nil {
			return err
		}
		for _, id := range ids {
			from := t.from[id]
			if !slices.Contains(held, string(from.run)) {
				continue
			}
			st, err := x.Run(journal.RunID(id))
			if err != nil {
				return err
			}
			if st == nil || st.Status.Ended() {
				continue
			}
			if !from.started(st) {
				other = append(other, id)
				continue
			}
			if ok, err := f.passEnded(x, st.Run, nil); err != nil {
				return err
			} else if !ok {
				continue
			}
			cs, err := s.Store.Cancel(ctx, st.Run, now, false)
			if err != nil {
				return err
			}
			changes = append(changes, cs...)
			asked++
		}
		return nil
	})
	if err != nil {
		return false, err
	}
	f.asked += asked
	f.changes = append(f.changes, changes...)
	for _, id := range other {
		f.other[id] = true
	}
	return dead, nil
}

// anys are ids as arguments.
func anys(ids []string) []any {
	out := make([]any, len(ids))
	for i, id := range ids {
		out[i] = id
	}
	return out
}
