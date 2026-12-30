package journal

import (
	"slices"
	"time"
)

// PrunedPast is what PruneOld took out of a run.
type PrunedPast struct {
	Instances []string // the generations pruned, by instance id: their group rows go too
	LetGo     []RunID  // runs that no attempt or generation still kept names
}

// OldestGeneration is when the oldest generation of a live run that PruneOld
// has not taken ended by continuing; zero: it has none.
func (st *RunState) OldestGeneration() time.Time {
	var out time.Time
	for _, p := range st.Past {
		if p.old() && (out.IsZero() || p.Ended.Before(out)) {
			out = p.Ended
		}
	}
	return out
}

// old reports whether the stretch ended a generation that is not pruned.
func (p *PastState) old() bool { return p.Offerable && p.Pruned == nil && !p.Ended.IsZero() }

// PruneOld leaves a line in place of each generation of a live run that ended
// by continuing before the time (design 4.18, "How an ended generation is
// pruned"), unless a run below it is not final. It changes st alone; the
// backend deletes the rest in the same write.
func PruneOld(tx Tx, st *RunState, before time.Time) (PrunedPast, error) {
	var out PrunedPast
	if st.Status.Stopped() {
		return out, nil
	}
	var old [][2]int // from, to in st.Past
	for i, p := range st.Past {
		if !p.old() || !p.Ended.Before(before) {
			continue
		}
		from := i // with the attempts made inside the generation
		for from > 0 && st.Past[from-1].Generation == p.Generation && st.Past[from-1].Pruned == nil {
			from--
		}
		final := true
		for j, s := range st.Past {
			if (j < from || j > i) && !st.late(j, i) {
				continue
			}
			ok, err := allFinal(tx, s.Children, map[RunID]bool{st.Run: true})
			if err != nil {
				return out, err
			}
			final = final && ok
		}
		if final {
			old = append(old, [2]int{from, i})
		}
	}
	if len(old) == 0 {
		return out, nil
	}
	stood := map[[2]int]bool{} // generation, attempt
	for _, s := range st.view().Stands() {
		stood[[2]int{s.Generation, s.Attempt}] = true
	}
	var links []ChildLink
	gone := map[*PastState]bool{}
	for _, r := range old {
		for j, p := range st.Past {
			if st.late(j, r[1]) {
				links, gone[p] = append(links, p.Children...), true
			}
		}
		for i := r[0]; i <= r[1]; i++ {
			p := st.Past[i]
			links = append(links, p.Children...)
			out.Instances = append(out.Instances, p.Instance)
			st.Past[i] = &PastState{Generation: p.Generation, Attempt: p.Attempt, Offerable: p.Offerable, Ended: p.Ended,
				Pruned: &PrunedStretch{Stood: stood[[2]int{p.Generation, p.Attempt}], Children: len(runsOf(p.Children)), Took: p.Offerable && p.tookSignals()}}
		}
	}
	st.Past = slices.DeleteFunc(st.Past, func(p *PastState) bool { return gone[p] })
	out.Instances = slices.Compact(out.Instances)
	kept := map[RunID]bool{}
	for _, l := range st.Children {
		kept[l.Run] = true
	}
	for _, p := range st.Past {
		for _, l := range p.Children {
			kept[l.Run] = true
		}
	}
	for _, id := range runsOf(links) {
		if !kept[id] {
			out.LetGo = append(out.LetGo, id)
		}
	}
	return out, nil
}

// late reports whether the j-th stretch is what reached the generation that
// the i-th ended after its end, as a detached child's end does. It goes with
// that generation and leaves no line of its own.
func (st *RunState) late(j, i int) bool {
	p, end := st.Past[j], st.Past[i]
	return j > i && !p.Offerable && p.Pruned == nil && p.Instance == end.Instance && p.Generation == end.Generation && p.Attempt == end.Attempt
}

// allFinal reports whether every run of links and below them is final or gone.
func allFinal(tx Tx, links []ChildLink, seen map[RunID]bool) (bool, error) {
	for _, l := range links {
		if seen[l.Run] {
			continue
		}
		seen[l.Run] = true
		c, err := tx.Run(l.Run)
		if err != nil {
			return false, err
		}
		if c == nil {
			continue
		}
		if !c.Status.Ended() {
			return false, nil
		}
		below := slices.Clone(c.Children)
		for _, p := range c.Past {
			below = append(below, p.Children...)
		}
		if ok, err := allFinal(tx, below, seen); !ok || err != nil {
			return false, err
		}
	}
	return true, nil
}

// runsOf are the runs of the links, each once.
func runsOf(links []ChildLink) []RunID {
	var out []RunID
	had := map[RunID]bool{}
	for _, l := range links {
		if !had[l.Run] {
			had[l.Run], out = true, append(out, l.Run)
		}
	}
	return out
}

// tookSignals reports whether a start again would offer signals of the stretch.
func (p *PastState) tookSignals() bool {
	return slices.ContainsFunc(p.Records, func(r *Stored) bool {
		_, internal := AddressOf(r.Record.ID)
		return r.Record.Kind == KindSignal && !internal
	})
}
