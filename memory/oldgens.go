package memory

import (
	"slices"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

// pruneOld prunes the old generations of up to N live runs, the oldest first.
func (b *Backend) pruneOld(req engine.PruneRequest) error {
	n, ids := 0, b.sortedIDs()
	slices.SortStableFunc(ids, func(x, y workflow.RunID) int {
		return b.runs[x].OldestGeneration().Compare(b.runs[y].OldestGeneration())
	})
	for _, id := range ids {
		if n == req.N {
			break
		}
		got, err := journal.PruneOld(b.runs[id], req.Before, func(below []workflow.RunID) (bool, error) { return b.allFinal(below, map[workflow.RunID]bool{}), nil })
		if err != nil {
			return err
		}
		if len(got.Instances) == 0 {
			continue
		}
		n++
		for k := range b.groups {
			if a, ok := journal.ParseAddress(k.group); ok && k.parent == id && slices.Contains(got.Instances, a.Instance) {
				delete(b.groups, k)
			}
		}
	}
	return nil
}

// allFinal reports whether every one of the runs and below them is final or gone.
func (b *Backend) allFinal(ids []workflow.RunID, seen map[workflow.RunID]bool) bool {
	for _, id := range ids {
		st := b.runs[id]
		if st == nil || seen[id] {
			continue
		}
		seen[id] = true
		if !st.Status.Ended() {
			return false
		}
		var below []workflow.RunID
		for _, l := range st.Children {
			below = append(below, l.Run)
		}
		for _, p := range st.Past {
			for _, l := range p.Children {
				below = append(below, l.Run)
			}
		}
		if !b.allFinal(below, seen) {
			return false
		}
	}
	return true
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
