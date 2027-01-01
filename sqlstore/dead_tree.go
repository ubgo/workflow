package sqlstore

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/ubgo/workflow/journal"
)

// How a dead run ends with the runs its end cancels, its family.
//
//  1. A walk without locks finds the family.
//  2. A small one ends in one transaction, as Cancel does.
//  3. Of a large one the runs between are held down first, from the top, so that no
//     claim goes on with one whose children are cancelled.
//  4. Then the runs below are cancelled from the deepest up, deadPart at a time, each
//     part committed: a claim that is cut off keeps its progress, and the next goes on
//     from there. It walks again until what is left is small.
//
//  5. A run that nobody can read is passed over. The others are cancelled, but not those
//     above it: they wait, held down, and with them the dead run, until it can be read.
//     A newer release may have written it, and would run it under a parent that ended.
//     A walk knows those that the ones before it met, and looks at others in their place,
//     as it does for runs that another call started since. A claim goes on so for
//     deadBudget, and the next one begins again: with very many of them some stay unseen.
//
// So runs are cancelled before the ones above them. No claim takes the dead run, nor one
// held down. A list, and an observer, may see one that waited for its children queued for
// a moment, before it is cancelled too. And it loses nothing: a worker that was only
// slow, and renews now, can end the run in no way that keeps these.

// deadFamily is the end of one dead run and of what its end cancels.
type deadFamily struct {
	b       *Backend
	root    journal.RunID
	other   map[string]bool // linked, but another call started them since: this end does not cancel them
	changes []journal.Change
	asked   int // runs a part cancelled, or asked to stop
	bad     damagedRuns
}

// deadTree is what a walk without locks found below a dead run: the runs its end
// cancels, by their depth from 1 on. Depth 0 is the dead run.
type deadTree struct {
	byDepth   map[int][]string
	parents   map[int][]string    // the runs of a depth that have children in the next one
	unheld    map[int][]string    // those of parents that no claim held down yet
	startedBy map[string]deadCall // by child
	total     int
	moreBelow bool // it left some for the next walk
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

// end ends the family; done is false when the time was spent before that.
func (f *deadFamily) end(ctx context.Context, spent func() bool) (done bool, err error) {
	for {
		known := len(f.bad) + len(f.other)
		t, err := f.walk(ctx)
		if err != nil || t == nil {
			return err == nil, err
		}
		if t.total <= deadPart && !t.moreBelow && len(f.bad) == 0 {
			done, err := f.endAll(ctx, t)
			if !f.unread(err) {
				return done, err
			}
		}
		if err := f.holdDown(ctx, t); err != nil {
			return false, err
		}
		before := f.asked + len(f.other)
		for d := len(t.byDepth) - 1; d >= 1; d-- {
			for ids := range slices.Chunk(t.byDepth[d], deadPart) {
				asked := f.asked
				if dead, err := f.endReadable(ctx, t, ids, spent); err != nil || !dead {
					return err == nil, err
				}
				if spent() && f.asked > asked { // after a part that saved nothing the next claim would begin with it again
					return false, nil
				}
			}
		}
		if f.asked+len(f.other) == before {
			if t.moreBelow && len(f.bad)+len(f.other) > known && !spent() {
				continue // the next walk looks at others in the place of those this one passed over
			}
			if len(f.bad) > 0 {
				return false, f.bad.err()
			}
			return false, errors.New("sqlstore: the runs below it change while they are cancelled")
		}
	}
}

// unread reports whether err is of a run that cannot be read, and notes that run.
func (f *deadFamily) unread(err error) bool {
	var bad *unreadableError
	if !errors.As(err, &bad) {
		return false
	}
	if !f.knownBad(bad.run) {
		f.bad = append(f.bad, bad)
	}
	return true
}

// knownBad reports whether this end met the run before and could not read it.
func (f *deadFamily) knownBad(id journal.RunID) bool {
	return slices.ContainsFunc(f.bad, func(b *unreadableError) bool { return b.run == id })
}

// children are the runs a cancel of st goes on to (live), and the rest of its links
// that are not detached: ended, or running and asked to cancel, which stop by
// themselves.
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
		got, err := x.strings(`SELECT id FROM {runs}
	WHERE id IN (`+marks(len(part))+`) AND status NOT IN `+endedStatuses+`
		AND NOT (status = 'running' AND cancel_asked = 1) AND pruned = 0`, stringArgs(part)...)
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

// walk reads the family a level at a time; nil when the dead run ended. It goes on
// below at most deadPart runs of a level, besides those it knows as unreadable: the
// rest wait for the next walk.
func (f *deadFamily) walk(ctx context.Context) (t *deadTree, err error) {
	err = f.b.s.read(ctx, laneClaim, func(x *sqlTx) error {
		st, err := x.Run(f.root)
		if err != nil || st == nil || st.Status.Ended() {
			return err
		}
		t = &deadTree{
			byDepth:   map[int][]string{0: {string(f.root)}},
			parents:   map[int][]string{},
			unheld:    map[int][]string{},
			startedBy: map[string]deadCall{},
		}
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
				t.parents[d] = append(t.parents[d], string(p.Run))
				if x.rows[p.Run].deadAt != heldDown {
					t.unheld[d] = append(t.unheld[d], string(p.Run))
				}
				ids = append(ids, live...)
				for _, l := range p.Children {
					c := t.startedBy[string(l.Run)]
					c.run, c.instance, c.records = p.Run, p.Instance, append(c.records, l.Record)
					t.startedBy[string(l.Run)] = c
				}
			}
			if len(ids) == 0 {
				return nil
			}
			var deeper []string
			for part := range slices.Chunk(ids, lockChunk) {
				got, err := x.strings(`SELECT r.id FROM {runs} r
	WHERE r.id IN (`+marks(len(part))+`) AND r.status <> 'running'
		AND EXISTS (SELECT 1 FROM {runs} k WHERE k.parent = r.id AND k.status NOT IN `+endedStatuses+` AND k.pruned = 0)`, stringArgs(part)...)
				if err != nil {
					return err
				}
				deeper = append(deeper, got...)
			}
			down = nil
			leave := map[string]bool{}
			looked := 0
			for _, id := range deeper {
				if f.knownBad(journal.RunID(id)) {
					leave[id] = true
					continue
				}
				if looked == deadPart {
					leave[id], t.moreBelow = true, true
					continue
				}
				looked++
				st, err := x.Run(journal.RunID(id))
				if f.unread(err) { // what is below it stays
					leave[id] = true
					continue
				}
				if err != nil {
					return err
				}
				if st == nil || !t.startedBy[id].started(st) {
					leave[id], f.other[id] = true, true
					continue
				}
				down = append(down, st)
			}
			t.byDepth[d+1] = slices.DeleteFunc(ids, func(id string) bool { return leave[id] })
			t.total += len(t.byDepth[d+1])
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
	err = s.inTxLane(ctx, laneClaim, func(x *sqlTx) error {
		cs, done = nil, false
		if err := x.waitLess(); err != nil {
			return err
		}
		if err := x.lockLevels(t.byDepth, t.parents); err != nil { // "The lock order", lockorder.go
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
		if err := x.lockAbove(st); err != nil {
			return err
		}
		locked := map[string]bool{}
		for _, ids := range t.byDepth {
			for _, id := range ids {
				locked[id] = true
			}
		}
		for _, ids := range t.byDepth {
			for _, id := range ids {
				if ok, err := f.passEnded(x, journal.RunID(id), locked); err != nil || !ok {
					return err
				}
			}
		}
		done = true
		cs, err = s.rules.Cancel(x.ctx, f.root, now, true)
		return err
	})
	if err != nil {
		return false, err
	}
	f.changes = append(f.changes, cs...)
	return done, nil
}

// passEnded makes the cancel of a run pass over the children it has nothing to do
// with, without reading each. It answers false when one it goes on to is not among
// locked. A running child is only asked to stop, and none below it is reached.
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

// holdDown keeps claims from the runs between the dead one and those cancelled before
// them: one whose children are cancelled is due, and would go on with code that a
// cancel from above never lets run. It goes from the top down, so none is taken below
// one that is held. A run a worker has is passed over: it is only asked to stop. So is
// one that another call started since the walk: this end does not cancel it, and
// nobody else would let it go again.
func (f *deadFamily) holdDown(ctx context.Context, t *deadTree) error {
	s := f.b.s
	for d := 1; d < len(t.byDepth); d++ {
		for part := range slices.Chunk(t.unheld[d], lockChunk) {
			err := s.inTxLane(ctx, laneClaim, func(x *sqlTx) error {
				if err := x.waitLess(); err != nil {
					return err
				}
				if err := x.lockIDs("SELECT id FROM {runs} WHERE id IN (%s) ORDER BY id"+x.forUpdate(), part); err != nil {
					return err
				}
				if dead, err := f.dead(x); err != nil || !dead {
					return err
				}
				return f.hold(x, t, part)
			})
			if err != nil {
				return err
			}
		}
	}
	return nil
}

// hold marks those of the locked runs whose current attempt is of the call by which the
// walk found them. The save writes the mark with the rest of the row.
func (f *deadFamily) hold(x *sqlTx, t *deadTree, ids []string) error {
	for _, id := range ids {
		st, err := x.Run(journal.RunID(id))
		if f.unread(err) {
			continue
		}
		if err != nil {
			return err
		}
		if st != nil && st.Status != journal.RunRunning && !st.Status.Ended() && t.startedBy[id].started(st) {
			x.rows[st.Run].deadAt = heldDown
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
	const q = `SELECT id FROM {runs}
	WHERE id = ? AND status = 'running' AND cancel_asked = 1 AND lease_until > 0 AND lease_until <= ?`
	ids, err := x.strings(q, string(f.root), nanos(now))
	return len(ids) == 1, err
}

// endReadable is endPart that a row nobody can read does not stop: the end of a run
// writes others too, its parent's group or a run that waits for it. Then each of the
// runs gets a transaction of its own, as long as the time is not spent, and only those
// that need that row stay.
func (f *deadFamily) endReadable(ctx context.Context, t *deadTree, ids []string, spent func() bool) (dead bool, err error) {
	asked := f.asked
	dead, err = f.endPart(ctx, t, ids)
	if !f.unread(err) {
		return dead, err
	}
	for _, id := range ids {
		dead, err = f.endPart(ctx, t, []string{id})
		if !f.unread(err) && (err != nil || !dead) {
			return dead, err
		}
		if spent() && f.asked > asked {
			break // end looks at the time too
		}
	}
	return true, nil
}

// endPart cancels runs of one depth, in one transaction, but those that have
// live children of their own or whose parent is not held down: the next walk
// finds them. dead is false when the family's run is dead no more.
func (f *deadFamily) endPart(ctx context.Context, t *deadTree, ids []string) (dead bool, err error) {
	var above []string
	for _, id := range ids {
		above = append(above, string(t.startedBy[id].run))
	}
	slices.Sort(above)
	above = slices.Compact(above)
	var part partEnd
	err = f.b.s.inTxLane(ctx, laneClaim, func(x *sqlTx) error {
		part, dead = partEnd{}, false
		if err := x.waitLess(); err != nil {
			return err
		}
		if err := x.lockDepth(above, ids); err != nil {
			return err
		}
		if dead, err = f.dead(x); err != nil || !dead {
			return err
		}
		held, err := f.heldDownOf(x, above)
		if err != nil {
			return err
		}
		now, err := x.now()
		if err != nil {
			return err
		}
		for _, id := range ids {
			from := t.startedBy[id]
			if !slices.Contains(held, string(from.run)) {
				continue
			}
			if err := f.endChild(x, &part, id, from, now); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return false, err
	}
	f.asked += part.asked
	f.changes = append(f.changes, part.changes...)
	for _, id := range part.other {
		f.other[id] = true
	}
	return dead, nil
}

// partEnd is what one transaction of endPart did.
type partEnd struct {
	asked   int              // the runs it cancelled
	changes []journal.Change // of those
	other   []string         // the runs that another call of their parent started: not of this family
}

// lockDepth locks runs of one depth and then the runs above them, as endAll does.
func (x *sqlTx) lockDepth(above, ids []string) error {
	if err := x.lockLevels(map[int][]string{0: above, 1: ids}, map[int][]string{0: above}); err != nil {
		return err
	}
	if !x.s.pg() {
		return nil
	}
	return x.lockIDs("SELECT id FROM {runs} WHERE id IN (%s) ORDER BY id"+x.s.forUpdate(), above)
}

// heldDownOf are those of the runs that start nothing any more: the family's own
// run, and the ones holdDown marked.
func (f *deadFamily) heldDownOf(x *sqlTx, runs []string) ([]string, error) {
	q := "SELECT id FROM {runs} WHERE id IN (" + marks(len(runs)) + ") AND (id = ? OR dead_at = ?)"
	return x.strings(q, append(stringArgs(runs), string(f.root), int64(heldDown))...)
}

// endChild cancels the run id, which from started, unless it has ended, another
// call has it now, or it has live children. It writes into part what it did.
func (f *deadFamily) endChild(x *sqlTx, part *partEnd, id string, from deadCall, now time.Time) error {
	st, err := x.Run(journal.RunID(id))
	if f.unread(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if st == nil || st.Status.Ended() {
		return nil
	}
	if !from.started(st) {
		part.other = append(part.other, id)
		return nil
	}
	if ok, err := f.passEnded(x, st.Run, nil); err != nil || !ok {
		return err
	}
	cs, err := x.s.rules.Cancel(x.ctx, st.Run, now, false)
	if err != nil {
		return err
	}
	part.changes = append(part.changes, cs...)
	part.asked++
	return nil
}
