package journal

import (
	"errors"
	"slices"
	"time"
)

// PrunedPast is what PruneOld took out of a run.
type PrunedPast struct {
	Instances []string // the generations pruned, by instance id: their group rows go too
	LetGo     []RunID  // runs that no attempt or generation still kept names: RunState.LetGo is set on each, and on the children of one that is deleted
}

// lookAgainMax bounds how long PruneOld leaves a run whose old generation had to
// stay.
const lookAgainMax = 24 * time.Hour

// OldestGeneration is when the oldest generation of a live run that PruneOld
// has not taken ended by continuing; zero: it has none. While one had to stay
// it is later, so that a run nothing can be done about is not read by every
// prune.
func (st *RunState) OldestGeneration() time.Time {
	var out time.Time
	for _, p := range st.Past {
		if p.isOld() && (out.IsZero() || p.Ended.Before(out)) {
			out = p.Ended
		}
	}
	if !out.IsZero() && st.LookAgain.After(out) {
		return st.LookAgain
	}
	return out
}

// isOld reports whether the stretch ended a generation that is not pruned.
func (p *PastState) isOld() bool { return p.Offerable && p.Pruned == nil && !p.Ended.IsZero() }

// stretchesOfGeneration are the places in Past of the generation that the i-th
// stretch ended: every attempt made inside it. Attempts count up over the generations,
// and the one that ended the generation before began this one.
func (st *RunState) stretchesOfGeneration(i int) []int {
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

// isNeededByOlder reports whether the generation made a request, or ran a body,
// that an older stretch still kept made too: what it came to says what became
// of the older try, so it stays as long (View.Stands). So does a refused call at the
// place of an older one: a refund linked to it may be of that one (Stretch.isToldBy).
func (st *RunState) isNeededByOlder(gen []int) bool {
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
		for _, r := range st.Past[j].Records { // it sent nothing, and a refund linked to it is of the older one
			if r.Record.Meant != "" {
				keys[r.Record.Meant] = true
			}
		}
	}
	refused := map[string]bool{} // by place
	for _, j := range gen {
		for _, r := range st.Past[j].Records {
			if r.Record.isRefused() {
				refused[st.Past[j].Instance+" "+r.Record.Key] = true
			}
		}
	}
	found := false
	for j, p := range st.Past[:last] {
		if slices.Contains(gen, j) {
			continue
		}
		each(p, func(k string) { found = found || keys[k] })
		for _, r := range p.Records {
			found = found || r.Record.isEffect() && refused[p.Instance+" "+r.Record.Key]
		}
	}
	return found
}

// GaveBack reports whether the run holds a compensation that is or may be done,
// or a pruned generation that did. It says nothing of the runs below it.
func (st *RunState) GaveBack() bool {
	return len(st.view().compensations(func(Record, Stretch) bool { return true })) > 0 ||
		slices.ContainsFunc(st.Past, func(p *PastState) bool { return p.Pruned != nil && p.Pruned.GaveBack })
}

// Below is what PruneOld asks of a set of runs and every run below them.
type Below struct {
	Final    func([]RunID) (bool, error) // each is final or gone
	GaveBack func([]RunID) (bool, error) // one that is there gave something back, or may have (RunState.GaveBack)
	// Open reads the runs and every run below them as they are now: the answer gives each, nil
	// for one that is gone. It is asked for a part of them at a time.
	Open func([]RunID) (func(RunID) (*RunState, error), error)
}

// PruneOld leaves a line in place of each generation of a live run that ended
// by continuing before the time, unless a run below it is not final or an older
// attempt needs it. The run forgets the ids of the deliveries that went with the
// generation: another one with such an id is kept as a new signal. It changes st
// alone; the backend deletes the rest in the same write.
func PruneOld(st *RunState, before time.Time, runs Below) (PrunedPast, error) {
	var out PrunedPast
	if oldest := st.OldestGeneration(); st.Status.Stopped() || oldest.IsZero() || !oldest.Before(before) {
		return out, nil
	}
	was := st.whatStood()
	var links []ChildLink
	var stays time.Time // when the oldest one that must stay ended
	st.LookAgain = time.Time{}
	for i, end := range st.Past {
		if !end.isOld() || !end.Ended.Before(before) {
			continue
		}
		gen := st.stretchesOfGeneration(i)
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
		if !ok || st.isNeededByOlder(gen) {
			if stays.IsZero() || end.Ended.Before(stays) {
				stays = end.Ended
			}
			continue
		}
		links = append(links, below...)
		out.Instances = append(out.Instances, end.Instance)
		if err := st.leaveLines(i, gen, was, runs); err != nil {
			return out, err
		}
	}
	if !stays.IsZero() {
		st.LookAgain = before.Add(min(before.Sub(stays)/8, lookAgainMax))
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

// stood says what of one attempt of one generation stood: something, whether something is
// left of it, and whether a compensation of the run would leave doubt about it, as the run
// is now and if it ends done. wentOn: a child of it went on alone, and told of less than it may
// have done by now. view is the run as it was read.
type stood struct {
	any, left, doubt, doubtIfDone, wentOn map[[2]int]bool
	view                                  View
}

// whatStood reads it before anything is pruned, by what the children told: askBelow asks them.
func (st *RunState) whatStood() stood {
	out := stood{map[[2]int]bool{}, map[[2]int]bool{}, map[[2]int]bool{}, map[[2]int]bool{}, map[[2]int]bool{}, st.view().withUndone()}
	v := out.view.asTold(func(s Stretch) { out.wentOn[[2]int{s.Generation, s.Attempt}] = true })
	stands := v.Stands()
	for _, s := range stands {
		out.any[[2]int{s.Generation, s.Attempt}] = true
	}
	for _, x := range v.left(stands) {
		out.left[[2]int{x.Generation, x.Attempt}] = true
	}
	for _, x := range v.untold(stands) {
		out.doubt[[2]int{x.Generation, x.Attempt}] = true
	}
	v.Status = RunDone
	for _, x := range v.untold(stands) {
		out.doubtIfDone[[2]int{x.Generation, x.Attempt}] = true
	}
	return out
}

// openAtOnce is how many children of a generation a prune opens at a time.
const openAtOnce = 200

// errFound ends a walk at the first thing that stands.
var errFound = errors.New("journal: something stands")

// askBelow opens the runs that the attempt made started, and those below them: what a child
// told at its end is old once it was reset or resumed alone, which it may be when this run has
// gone on. left: something in them stands, or may, and no compensation above gave it back. gave:
// a child that is a compensation did something, or may have, whatever it told. A run that is
// gone may have done anything. A child that a later attempt asked again is that one's. What is
// known to be true is given, and no run is opened for it.
func (was stood) askBelow(made [2]int, left, gave bool, runs Below) (isLeft, hasGiven bool, err error) {
	var started []startedRun
	for c := range was.view.startedRuns() {
		if made == [2]int{c.in.Generation, c.in.Attempt} {
			started = append(started, c)
		}
	}
	isKnown := func(c startedRun) bool { return c.compensates && gave || !c.compensates && left }
	for part := range slices.Chunk(started, openAtOnce) {
		if part = slices.DeleteFunc(part, isKnown); len(part) == 0 {
			continue
		}
		ids := make([]RunID, 0, len(part))
		for _, c := range part {
			ids = append(ids, c.Run)
		}
		open, err := runs.Open(ids)
		if err != nil {
			return false, false, err
		}
		for _, c := range part {
			found, claim := &left, was.view.claimOnChild(c, "", compensationClaim{})
			if c.compensates {
				found, claim = &gave, compensationClaim{}
			}
			if isKnown(c) {
				continue
			}
			if *found, err = standsBelow(c.Run, claim, open); err != nil {
				return false, false, err
			}
		}
	}
	return left, gave, nil
}

// standsBelow reports whether something in the run, on which claim is the claim, or in one
// below it stands or may.
func standsBelow(id RunID, claim compensationClaim, open func(RunID) (*RunState, error)) (bool, error) {
	read := func(id RunID) (View, error) {
		st, err := open(id)
		if err != nil {
			return View{}, err
		}
		if st == nil {
			return View{}, ErrNotFound
		}
		return st.view(), nil
	}
	err := standingWalk{read, func(s Standing) error {
		if s.Word == UndoneDone || s.Reached { // Reached: a later try of the same speaks for it
			return nil
		}
		return errFound
	}}.run(id, "", claim, false)
	if errors.Is(err, errFound) {
		return true, nil
	}
	return false, err
}

// leaveLines leaves one line for each attempt of the generation that the i-th
// stretch ended.
func (st *RunState) leaveLines(i int, gen []int, was stood, below Below) (err error) {
	took := st.Past[i].hasTakenSignals()
	v := st.view() // before any line replaces what it says
	for _, j := range gen {
		p := st.Past[j]
		for _, r := range p.Records { // no other end is sent under this name
			if _, internal := AddressOf(r.Record.ID); internal {
				delete(st.SignalCount, r.Record.ID)
			}
		}
		made, runs := [2]int{p.Generation, p.Attempt}, runsOf(p.Children)
		gave := len(v.compensations(func(_ Record, s Stretch) bool { return s.Generation == p.Generation && s.Attempt == p.Attempt })) > 0
		if !gave && len(runs) > 0 {
			if gave, err = below.GaveBack(runs); err != nil {
				return err
			}
		}
		if len(runs) > 0 {
			left, refunded, err := was.askBelow(made, was.left[made], gave, below)
			if err != nil {
				return err
			}
			if left && (!was.left[made] || was.wentOn[made]) { // the children did more than they told, or may have
				was.any[made], was.left[made], was.doubt[made] = true, true, true
			}
			if refunded && !gave { // and the run does not know of what it gave back
				gave, was.doubt[made] = true, true
			}
		}
		st.Past[j] = &PastState{Generation: p.Generation, Attempt: p.Attempt, Offerable: p.Offerable, Ended: p.Ended,
			Pruned: &PrunedStretch{Stood: was.any[made], Children: len(runs), Took: j == i && took, GaveBack: gave,
				NothingLeft: (was.any[made] || len(runs) > 0) && !was.left[made],
				Doubt:       was.doubt[made],
				SureIfDone:  was.any[made] && !was.doubt[made] && !was.doubtIfDone[made],
				Instance:    p.Instance}}
	}
	return nil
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

// hasTakenSignals reports whether a start again would offer signals of the
// stretch.
func (p *PastState) hasTakenSignals() bool {
	return slices.ContainsFunc(p.Records, func(r *Stored) bool {
		_, internal := AddressOf(r.Record.ID)
		return r.Record.Kind == KindSignal && !internal
	})
}
