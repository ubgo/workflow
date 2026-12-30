package memory

import (
	"slices"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// pruneOld prunes the old generations of up to N live runs, the oldest first.
func (b *Backend) pruneOld(req backend.PruneRequest) error {
	n, ids := 0, b.sortedIDs()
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
				return !b.anyBelow(kids, ids, map[workflow.RunID]bool{}, func(st *journal.RunState) bool { return !st.Status.Ended() }), nil
			},
			GaveBack: func(ids []workflow.RunID) (bool, error) {
				return b.anyBelow(kids, ids, map[workflow.RunID]bool{}, (*journal.RunState).GaveBack), nil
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
		for k := range b.groups {
			if a, ok := journal.ParseAddress(k.group); ok && k.parent == id && slices.Contains(got.Instances, a.Instance) {
				delete(b.groups, k)
			}
		}
	}
	return nil
}

// anyBelow reports whether one of the runs, or one below them, is so.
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

// names reports whether a run is there and a generation or attempt it still
// keeps started the child.
func (b *Backend) names(parent, child workflow.RunID) bool {
	st := b.runs[parent]
	if st == nil {
		return false
	}
	is := func(l journal.ChildLink) bool { return l.Run == child }
	return slices.ContainsFunc(st.Children, is) || slices.ContainsFunc(st.Past, func(p *journal.PastState) bool { return slices.ContainsFunc(p.Children, is) })
}
