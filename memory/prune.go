package memory

import (
	"context"
	"slices"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// Prune implements backend.Pruner: it deletes up to N runs that ended before
// Before, and the old generations of up to N that have not ended; it answers
// the runs it deleted. A kept key keeps its final status and what tells a
// repeat of its start from another request, until KeysBefore. A child stays
// while its parent may ask for it again, and the undo of a run while that run is
// there, so each deleted run has those looked at again that it kept.
// The backend prunes nothing by itself: without a call the runs stay in memory. With an
// N of 0 or below it deletes nothing, no kept key either.
func (b *Backend) Prune(_ context.Context, req backend.PruneRequest) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if req.N = backend.UpTo(req.N); req.N == 0 {
		return 0, nil
	}
	tied := b.ties()
	if err := b.pruneOld(req, tied); err != nil {
		return 0, err
	}
	pruned, named := 0, map[string]bool{}
	for look := b.sortedIDs(); len(look) > 0 && pruned < req.N; {
		var freed []workflow.RunID
		for _, id := range look {
			if pruned == req.N || b.runs[id] == nil || !b.mayGo(b.runs[id], tied, req.Before) {
				continue
			}
			for _, k := range slices.Concat(b.meta[id].limits, b.meta[id].reserved) {
				named[k.Key] = true
			}
			freed = append(freed, tied.kept[id]...)
			b.drop(b.runs[id], tied)
			pruned++
		}
		slices.Sort(freed)
		look = freed
	}
	b.forgetLimits(named)
	if !req.KeysBefore.IsZero() {
		b.forgetKeys(req.KeysBefore)
	}
	return pruned, nil
}

// forgetLimits deletes the caps of the keys that deleted runs named, where the cap came
// from an admission and no run that is left names the key: with a key for each customer
// they would grow without end. A cap that a person or a MaxOf chose stays.
func (b *Backend) forgetLimits(keys map[string]bool) {
	if len(keys) == 0 {
		return
	}
	for _, m := range b.meta {
		for _, k := range slices.Concat(m.limits, m.reserved) {
			delete(keys, k.Key)
		}
		for k := range m.held {
			delete(keys, k)
		}
	}
	for k := range keys {
		if row := b.limits[k]; row != nil && row.from == capByCode {
			delete(b.limits, k)
		}
	}
}

// ties are what one Prune asks about each run it deletes. They are found in one walk over all
// runs, and not in one for each of them: the lock is held meanwhile, and a lease that is not
// renewed in time is lost.
type ties struct {
	kept    map[workflow.RunID][]workflow.RunID        // by a run: its children and its undo runs, which stay while it is there
	made    map[workflow.RunID][]workflow.RunID        // by a run: those it made, pruned ones with a kept key too
	groups  map[workflow.RunID][]groupID               // by the parent
	started map[workflow.RunID]map[workflow.RunID]bool // by a parent that is there: the children it names (names)
}

func (b *Backend) ties() *ties {
	t := &ties{
		kept:    map[workflow.RunID][]workflow.RunID{},
		made:    map[workflow.RunID][]workflow.RunID{},
		groups:  map[workflow.RunID][]groupID{},
		started: map[workflow.RunID]map[workflow.RunID]bool{},
	}
	for id, st := range b.runs {
		if st.Parent != nil {
			t.kept[st.Parent.Run] = append(t.kept[st.Parent.Run], id)
		}
		if st.UndoOf != "" {
			t.kept[st.UndoOf] = append(t.kept[st.UndoOf], id)
		}
		if by := b.meta[id].madeBy; by != "" {
			t.made[by] = append(t.made[by], id)
		}
	}
	for id, p := range b.pruned {
		if p.madeBy != "" {
			t.made[p.madeBy] = append(t.made[p.madeBy], id)
		}
	}
	for g := range b.groups {
		t.groups[g.parent] = append(t.groups[g.parent], g)
	}
	return t
}

// mayGo reports whether a run ended before the time, and no undo of it began since, no parent is left that may
// ask for it again, the run it is the undo of is gone, and no operator holds it, who may
// be about to reset it.
func (b *Backend) mayGo(st *journal.RunState, tied *ties, before time.Time) bool {
	return st.Status.Ended() && !st.Ended.IsZero() && st.AgesFrom().Before(before) &&
		(st.Parent == nil || !b.names(tied, st.Parent.Run, st.Run)) && b.runs[st.UndoOf] == nil && !b.operatorHolds(st)
}

// names reports whether a run is there and a generation or attempt it still
// keeps started the child.
func (b *Backend) names(tied *ties, parent, child workflow.RunID) bool {
	st := b.runs[parent]
	if st == nil {
		return false
	}
	kids := tied.started[parent]
	if kids == nil {
		kids = map[workflow.RunID]bool{}
		for _, l := range st.Children {
			kids[l.Run] = true
		}
		for _, p := range st.Past {
			for _, l := range p.Children {
				kids[l.Run] = true
			}
		}
		tied.started[parent] = kids
	}
	return kids[child]
}

// drop deletes a run, but what its kept key still says of it.
func (b *Backend) drop(st *journal.RunState, tied *ties) {
	id, m := st.Run, b.meta[st.Run]
	b.makerGone(tied.made[id], st.Ended)
	if m.keepKey || m.library {
		p := prunedRun{
			flow:    st.Flow,
			key:     st.Key,
			inputFP: st.StartFP,
			status:  st.Status,
			madeBy:  m.madeBy,
			ended:   st.Ended,
		}
		if m.keyUntil.After(p.ended) {
			p.ended = m.keyUntil
		}
		b.pruned[id] = p
	} else if st.Key != "" && b.keys[keyOf(st.Flow, st.Key)] == id {
		delete(b.keys, keyOf(st.Flow, st.Key))
	}
	delete(b.runs, id)
	if st.LetGo {
		for _, k := range tied.kept[id] {
			if kid := b.runs[k]; kid != nil && kid.Parent != nil && kid.Parent.Run == id {
				kid.LetGo = true
			}
		}
	}
	for _, g := range tied.groups[id] {
		delete(b.groups, g)
	}
	delete(b.meta, id)
}

// pruneOld prunes the old generations of up to N live runs, the oldest first.
func (b *Backend) pruneOld(req backend.PruneRequest, tied *ties) error {
	n := 0
	ids := b.sortedIDs()
	kids := map[workflow.RunID][]workflow.RunID{} // by the run that made them: a child let go has no link
	for _, id := range ids {
		if p := b.runs[id].Parent; p != nil {
			kids[p.Run] = append(kids[p.Run], id)
		}
	}
	slices.SortStableFunc(ids, func(x, y workflow.RunID) int {
		return b.runs[x].OldestGeneration().Compare(b.runs[y].OldestGeneration())
	})
	for _, id := range ids {
		if n == req.N {
			break
		}
		got, err := journal.PruneOld(b.runs[id], req.Before, journal.Below{
			Final: func(ids []workflow.RunID) (bool, error) {
				live := func(st *journal.RunState) bool { return !st.Status.Ended() }
				return !b.anyBelow(kids, ids, map[workflow.RunID]bool{}, live), nil
			},
			GaveBack: func(ids []workflow.RunID) (bool, error) {
				return b.anyBelow(kids, ids, map[workflow.RunID]bool{}, (*journal.RunState).GaveBack), nil
			},
			Open: func([]workflow.RunID) (func(workflow.RunID) (*journal.RunState, error), error) {
				return func(id workflow.RunID) (*journal.RunState, error) { return b.runs[id], nil }, nil
			},
		})
		if err != nil {
			return err
		}
		if len(got.Instances) == 0 {
			continue
		}
		n++
		for _, id := range got.LetGo {
			if st := b.runs[id]; st != nil {
				st.LetGo = true
			}
		}
		for _, k := range tied.groups[id] {
			if a, ok := journal.ParseAddress(k.group); ok && slices.Contains(got.Instances, a.Instance) {
				delete(b.groups, k)
			}
		}
	}
	return nil
}

// anyBelow reports whether so holds for one of the runs, or for one below
// them. kids are the runs each run made, and seen the ones already asked.
func (b *Backend) anyBelow(kids map[workflow.RunID][]workflow.RunID, ids []workflow.RunID, seen map[workflow.RunID]bool, so func(*journal.RunState) bool) bool {
	for _, id := range ids {
		st := b.runs[id]
		if st == nil || seen[id] {
			continue
		}
		seen[id] = true
		if so(st) {
			return true
		}
		if b.anyBelow(kids, kids[id], seen, so) {
			return true
		}
	}
	return false
}
