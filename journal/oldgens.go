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

// lookAgainMax bounds how long PruneOld leaves a run whose old generation had to
// stay.
const lookAgainMax = 24 * time.Hour

// LookAgainAt is when a prune up to before looks again at a generation that ended
// then and could not go.
func LookAgainAt(ended, before time.Time) time.Time {
	return before.Add(min(before.Sub(ended)/8, lookAgainMax))
}

// OldestGeneration is when the oldest generation of a live run that PruneOld
// has not taken ended by continuing; zero: it has none. While one had to stay
// it is later, so that a run nothing can be done about is not read by every
// prune.
func (st *RunState) OldestGeneration() time.Time {
	var out time.Time
	for _, p := range st.Past {
		if p.old() && (out.IsZero() || p.Ended.Before(out)) {
			out = p.Ended
		}
	}
	if !out.IsZero() && st.LookAgain.After(out) {
		return st.LookAgain
	}
	return out
}

// old reports whether the stretch ended a generation that is not pruned.
func (p *PastState) old() bool { return p.Offerable && p.Pruned == nil && !p.Ended.IsZero() }

// generation is where in Past the generation that the i-th stretch ended is:
// every attempt made inside it, and what reached it after its end, as a
// detached child's end does. Attempts count up over the generations, and the
// one that ended the generation before began this one.
func (st *RunState) generation(i int) []int {
	end := st.Past[i]
	first := end.Attempt
	if end.Generation == 1 { // begun by the start, or by a start again, after an attempt that had come further
		first = 1
		for _, p := range st.Past {
			if p.Generation > 1 && p.Attempt < end.Attempt {
				first = max(first, p.Attempt+1)
			}
		}
	}
	for _, p := range st.Past[:i] {
		if p.Offerable && p.Generation == end.Generation-1 {
			first = p.Attempt
		}
	}
	var out []int
	for j, p := range st.Past {
		if j == i || !p.Offerable && p.Pruned == nil && p.Generation == end.Generation && p.Attempt >= first && p.Attempt <= end.Attempt {
			out = append(out, j)
		}
	}
	return out
}

// answersFor reports whether the generation made a request, or ran a body, that
// an older stretch still kept made too: what it came to says what became of the
// older try, so it stays as long (View.Stands).
func (st *RunState) answersFor(gen []int) bool {
	last := slices.Max(gen)
	keys := map[string]bool{}
	each := func(p *PastState, do func(string)) {
		do(p.BodyKey)
		for _, r := range p.Records {
			do(r.Record.Request)
		}
	}
	for _, j := range gen {
		each(st.Past[j], func(k string) { keys[k] = k != "" })
	}
	found := false
	for j, p := range st.Past[:last] {
		if !slices.Contains(gen, j) {
			each(p, func(k string) { found = found || keys[k] })
		}
	}
	return found
}

// GaveBack reports whether the run holds a compensation that is or may be done,
// or a pruned generation that did. It says nothing of the runs below it.
func (st *RunState) GaveBack() bool {
	return len(st.view().undoings(func(Record, Stretch) bool { return true })) > 0 ||
		slices.ContainsFunc(st.Past, func(p *PastState) bool { return p.Pruned != nil && p.Pruned.GaveBack })
}

// Below is what PruneOld asks of a set of runs and every run below them.
type Below struct {
	Final    func([]RunID) (bool, error) // each is final or gone
	GaveBack func([]RunID) (bool, error) // one that is there gave something back, or may have (RunState.GaveBack)
}

// PruneOld leaves a line in place of each generation of a live run that ended
// by continuing before the time (design 4.18, "How an ended generation is
// pruned"), unless a run below it is not final or an older attempt needs it.
// It changes st alone; the backend deletes the rest in the same write.
func PruneOld(st *RunState, before time.Time, runs Below) (PrunedPast, error) {
	var out PrunedPast
	if oldest := st.OldestGeneration(); st.Status.Stopped() || oldest.IsZero() || !oldest.Before(before) {
		return out, nil
	}
	stood := map[[2]int]bool{} // generation, attempt
	for _, s := range st.view().Stands() {
		stood[[2]int{s.Generation, s.Attempt}] = true
	}
	var links []ChildLink
	var stays time.Time // when the oldest one that must stay ended
	st.LookAgain = time.Time{}
	for i := 0; i < len(st.Past); i++ {
		end := st.Past[i]
		if !end.old() || !end.Ended.Before(before) {
			continue
		}
		gen := st.generation(i)
		var below []ChildLink
		for _, j := range gen {
			below = append(below, st.Past[j].Children...)
		}
		ok, err := true, error(nil)
		if len(below) > 0 {
			if ok, err = runs.Final(runsOf(below)); err != nil {
				return out, err
			}
		}
		if !ok || st.answersFor(gen) {
			if stays.IsZero() || end.Ended.Before(stays) {
				stays = end.Ended
			}
			continue
		}
		links = append(links, below...)
		out.Instances = append(out.Instances, end.Instance)
		gone, err := st.toLines(i, gen, stood, runs.GaveBack)
		if err != nil {
			return out, err
		}
		i -= gone
	}
	if !stays.IsZero() {
		st.LookAgain = LookAgainAt(stays, before)
	}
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

// toLines leaves one line for each attempt of the generation that the i-th
// stretch ended, and answers how many stretches before the i-th are gone.
func (st *RunState) toLines(i int, gen []int, stood map[[2]int]bool, below func([]RunID) (bool, error)) (before int, err error) {
	at := map[int]int{st.Past[i].Attempt: i} // where an attempt's line stands
	links := map[int][]ChildLink{}
	gone := map[*PastState]bool{}
	took := st.Past[i].tookSignals()
	for _, j := range gen {
		p := st.Past[j]
		links[p.Attempt] = append(links[p.Attempt], p.Children...)
		if _, ok := at[p.Attempt]; !ok {
			at[p.Attempt] = j
		}
		if at[p.Attempt] != j {
			gone[p] = true
			if j < i {
				before++
			}
		}
	}
	v := st.view() // before any line replaces what it says
	for attempt, j := range at {
		p := st.Past[j]
		runs := runsOf(links[attempt])
		gave := len(v.undoings(func(_ Record, s Stretch) bool { return s.Generation == p.Generation && s.Attempt == attempt })) > 0
		undid := ""
		if gave {
			undid = p.Instance
		}
		if !gave && len(runs) > 0 {
			if gave, err = below(runs); err != nil {
				return 0, err
			}
		}
		st.Past[j] = &PastState{Generation: p.Generation, Attempt: attempt, Offerable: p.Offerable, Ended: p.Ended,
			Pruned: &PrunedStretch{Undid: undid, Stood: stood[[2]int{p.Generation, attempt}], Children: len(runs), Took: j == i && took, GaveBack: gave}}
	}
	st.Past = slices.DeleteFunc(st.Past, func(p *PastState) bool { return gone[p] })
	return before, nil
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
