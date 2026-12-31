package journal

import (
	"errors"
	"slices"
	"time"
)

// This file is the one answer to "what of a run stands or may" (design 4.7,
// "What may stand"): View.Stands reads one run, and Standings walks from it to
// every run below. The definite no, the guard against a second effect, the
// notes of NextKey and undo all ask here, and nothing else judges it.

// Stand is one thing a run did in one attempt and generation that stands, or
// may.
type Stand struct {
	Generation int
	Attempt    int
	// Record is the call that did it: a Do, a Run, a Call or a Spawn with an
	// effect. The zero Record: the body itself, whose work is in no saved call,
	// or, with Pruned, a pruned generation.
	Record Record
	// Done: it happened. Else nobody knows whether it did.
	Done bool
	// GivenBack: every compensation of it is known done.
	GivenBack bool
	// Reached: a later attempt made the same request again, or ran the same
	// body to where it had its effect.
	Reached bool
	Pruned  bool

	sent string // the key it was asked for under, "" when nothing matches it
}

// Body reports whether it is the work of a body.
func (s Stand) Body() bool { return s.Record.Key == "" && !s.Pruned }

// Stands lists what of this run stands or may, the newest attempt first. A run
// below is not looked into: the record of the call that started it is listed,
// unless the child told that nothing of it does.
func (v View) Stands() []Stand {
	var out []Stand
	no := declinedKeys{}
	later := map[string]bool{} // the requests a newer stretch made
	bodies := reachedBodies{}
	for _, s := range v.stretches() {
		at := Stand{Generation: s.Generation, Attempt: s.Attempt}
		if s.Pruned != nil {
			if s.Pruned.Stood {
				at.Pruned = true
				out = append(out, at)
			}
			continue
		}
		no.add(s)
		for _, r := range s.Records {
			if !r.isStandingEffect() || r.Status != StatusDone && no.answers(r, s) {
				continue
			}
			x := at
			x.Record, x.Done, x.GivenBack = r, r.Status == StatusDone, v.isGivenBack(r, s)
			x.Reached = r.Request != "" && later[r.Request]
			if r.hasMatchedKey() {
				x.sent = s.keyOf(r)
			}
			out = append(out, x)
		}
		if end := s.Trace(); end == BodyDone || end == BodyUnknown && !(s.BodyKeyed && no[s.BodyKey]) {
			x := at
			x.Done, x.Reached = end == BodyDone, !bodies.hasMissed(s)
			if s.BodyKeyed {
				x.sent = s.BodyKey
			}
			out = append(out, x)
		}
		for _, r := range s.Records {
			later[r.Request] = true
		}
		if s.BodyEnd == BodyNo { // the answer of the whole job, also when it never read its key (owed asks more)
			no[s.BodyKey] = true
		}
		bodies.add(s.BodyKey, s.BodyEnd, s.Called)
	}
	return out
}

// isGivenBack reports whether an effect of a stretch was: every compensation of
// it is known done.
func (v View) isGivenBack(r Record, s Stretch) bool {
	w := v.claimOn(r, s)
	return w.made && !w.uncertain
}

// declinedKeys are the keys whose latest answer was a definite no. They are
// filled from the newest stretch to the oldest, so what a stretch is asked
// about was answered in it or later. The key of a body is never the key of a
// call, so whether a reader adds the no of a body too changes nothing for the
// calls.
type declinedKeys map[string]bool

// add notes the calls of a stretch that got a definite no.
func (no declinedKeys) add(s Stretch) {
	for _, r := range s.Records {
		if r.hasMatchedKey() && r.Declined() {
			no[s.keyOf(r)] = true
		}
	}
}

// answers reports whether the key that a call of stretch s was sent under got a
// definite no, in this stretch or later.
func (no declinedKeys) answers(r Record, s Stretch) bool {
	return r.hasMatchedKey() && no[s.keyOf(r)]
}

// keyOf is the key a call of the stretch was sent under.
func (s Stretch) keyOf(r Record) string { return WithDecline(r.Request, s.Declines[r.Request]) }

// reachedBodies are what later attempts did under each body key: what a trace
// needs to count as made again (design 4.7, "What may stand").
type reachedBodies map[string]struct{ done, called bool }

func (b reachedBodies) add(key string, end BodyEnd, called bool) {
	if key == "" {
		return
	}
	r := b[key]
	r.done, r.called = r.done || end == BodyDone, r.called || called
	b[key] = r
}

// hasMissed reports whether no later attempt reached the work of a stretch's
// body: a body that began and failed before it sent anything reaches nothing.
func (b reachedBodies) hasMissed(s Stretch) bool {
	later := b[s.BodyKey]
	return !later.done && (s.Trace() == BodyDone || !later.called)
}

// isLive reports whether a run may still act.
func (s RunStatus) isLive() bool {
	return s == RunQueued || s == RunRunning || s == RunWaiting || s == RunChanged
}

// compensationClaim is what the compensations of a call say of what the call
// did: that it was given back, or may have been. It covers a run below the call
// only when that run did nothing after the compensation was made. The zero claim
// covers nothing.
type compensationClaim struct {
	made      bool      // there is such a compensation
	lastMade  time.Time // when it was first made; of several, the last of them
	firstMade time.Time // of several, when the first of them was
	uncertain bool      // nobody knows whether it did its work
	inherited bool      // the run is itself one that undid something, so it is judged with that
	by        string    // the call that is the compensation
	lastBy    string    // the call that was made at lastMade
}

// claimOn is what the compensations of effect r, a record of stretch s, say.
func (v View) claimOn(r Record, s Stretch) (w compensationClaim) {
	for _, u := range v.compensationsOf(r, s) {
		if !w.made || u.first.After(w.lastMade) {
			w.lastMade, w.lastBy = u.first, callName(v.Generation, u.where, u.Key)
		}
		if !w.made || u.first.Before(w.firstMade) {
			w.firstMade = u.first
		}
		if !w.made || u.state == UndoneUnknown && !w.uncertain {
			w.by = callName(v.Generation, u.where, u.Key)
		}
		w.made, w.uncertain = true, w.uncertain || u.state == UndoneUnknown
	}
	return w
}

// covers reports whether the claim may hold for a run: for one that ended before
// the compensation was made, so nothing of it changed since.
func (w compensationClaim) covers(v View) bool {
	return w.inherited || w.made && v.Status != RunRunning && !v.LastPass.After(w.lastMade)
}

// forOwnEffects is the claim on what the run itself did, of a run it covers. When
// the run was at it between two compensations, only the later can have given that
// back, and nobody can say whether it did.
func (w compensationClaim) forOwnEffects(v View) compensationClaim {
	if w.made && !w.inherited && v.LastPass.After(w.firstMade) {
		w.uncertain, w.by = true, w.lastBy
	}
	return w
}

// Standing is one Stand of a run or of a run below it, or a run there that may
// still act (Live) or cannot be read (Gone).
type Standing struct {
	Stand
	Run  RunID
	Path string // the calls that lead to the run, as people name them
	// Generations is how many the run had: with more than one, a name of its
	// calls says which.
	Generations int
	Live, Gone  bool
	Stopping    bool // Live: it was asked to stop
	// Word is what the compensation that covers it did, its own or one of a call
	// above: UndoneDone (it was given back), UndoneUnknown (nobody knows), or ""
	// when none covers it.
	Word Undone
	By   string // the call that is that compensation, by its path; "" without a Word
}

// Standings calls yield for all that stands or may in the run and in every run
// below it, the run's own first. A compensation of a call covers what the last
// attempt of its child did, in every generation, and what the last attempt of
// each run that attempt called did: only in runs that ended before it was made,
// and never an effect that its own run tried to give back.
//
// A compensating call, and what is below it, is judged with the effect it undid:
// it is never yielded.
func Standings(read ReadRun, run RunID, yield func(Standing) error) error {
	return standingWalk{read, yield}.run(run, "", compensationClaim{}, false)
}

// standingWalk yields all that stands or may in a run and in the runs below it.
type standingWalk struct {
	read  ReadRun
	yield func(Standing) error
}

// run walks a run at the path at, on which above is the claim. stopping says that
// the run is asked to stop with what is above it.
func (w standingWalk) run(id RunID, at string, above compensationClaim, stopping bool) error {
	v, err := w.read(id)
	if errors.Is(err, ErrNotFound) {
		return w.yield(Standing{Run: id, Path: at, Gone: true})
	}
	if err != nil {
		return err
	}
	stopping = stopping || v.CancelAsked
	if v.Status.isLive() {
		if err := w.yield(Standing{Run: id, Path: at, Live: true, Stopping: stopping}); err != nil {
			return err
		}
	}
	if !above.covers(v) {
		above = compensationClaim{}
	}
	if err := w.own(id, v, at, above.forOwnEffects(v)); err != nil {
		return err
	}
	seen := map[RunID]bool{}
	for i, s := range v.stretches() { // the newest call of a run is the one its last attempt belongs to
		for _, l := range slices.Backward(s.Children) {
			if seen[l.Run] {
				continue
			}
			seen[l.Run] = true
			r := s.record(l.Record)
			if r.Compensates != "" {
				continue
			}
			if err := w.run(l.Run, v.pathTo(at, s, l), v.claimBelow(r, s, at, above), stopping && i == 0 && !v.Status.Ended() && !l.Detached); err != nil {
				return err
			}
		}
	}
	return nil
}

// own yields what the run itself did. above is the claim on it.
func (w standingWalk) own(id RunID, v View, at string, above compensationClaim) error {
	for _, s := range v.Stands() {
		r := s.Record
		if r.Kind == KindCall || r.Kind == KindSpawn || r.Compensates != "" {
			continue
		}
		x := Standing{Stand: s, Run: id, Path: at, Generations: v.Generation}
		switch c := v.claimBelow(r, v.stretchOf(s.Generation, s.Attempt), at, above); {
		case c.uncertain:
			x.Word, x.By = UndoneUnknown, c.by
		case c.made:
			x.Word, x.By = UndoneDone, c.by
		}
		if err := w.yield(x); err != nil {
			return err
		}
	}
	return nil
}

// claimBelow is the claim on what call r of stretch s did, when above is the claim
// on the run, which is at the path at: the run's own compensation of the call, or
// else the one above, which covers the last attempt only.
func (v View) claimBelow(r Record, s Stretch, at string, above compensationClaim) compensationClaim {
	last := s.Attempt == v.Attempt
	switch {
	case last && above.inherited:
		return above
	case v.hasTriedToUndo(r, s):
		c := v.claimOn(r, s)
		if c.made && at != "" {
			c.by, c.lastBy = at+"/"+c.by, at+"/"+c.lastBy
		}
		return c
	case last:
		return above
	}
	return compensationClaim{}
}

// pathTo is the path to child l of stretch s, of a run at the path at.
func (v View) pathTo(at string, s Stretch, l ChildLink) string {
	r := s.record(l.Record)
	name := callName(v.Generation, s.Generation, r.Key)
	if r.Kind == KindSpawn {
		name += "/" + shortItem(v.atStretch(s).childrenOf(r), l.Identity)
	}
	if at != "" {
		name = at + "/" + name
	}
	return name
}

// record is a call of the stretch, with its key alone when it is not there.
func (s Stretch) record(key string) Record {
	if i := slices.IndexFunc(s.Records, func(r Record) bool { return r.Key == key }); i >= 0 {
		return s.Records[i]
	}
	return Record{Key: key}
}

// hasTriedToUndo reports whether the run itself made a compensation of effect
// r, a record of its stretch s, whatever became of it. What it counted as given
// back its caller did not hear of, so no claim of the caller covers it.
func (v View) hasTriedToUndo(r Record, s Stretch) bool {
	return slices.ContainsFunc(v.stretches(), func(x Stretch) bool {
		return x.Instance == s.Instance && r.Attempt <= x.Attempt && x.Attempt <= s.Attempt &&
			slices.ContainsFunc(x.Records, func(c Record) bool { return c.Compensates == r.Key && r.Key != "" })
	})
}

// stretchOf is the stretch of one attempt in one generation.
func (v View) stretchOf(generation, attempt int) Stretch {
	all := v.stretches()
	return all[slices.IndexFunc(all, func(s Stretch) bool { return s.Generation == generation && s.Attempt == attempt })]
}

// stretches are every part of the run's history, the newest first.
func (v View) stretches() []Stretch {
	out := []Stretch{{Instance: v.Instance, Generation: v.Generation, Attempt: v.Attempt, Records: v.Records, Children: v.Children, Declines: v.Declines,
		BodyKey: v.BodyKey, BodyEnd: v.BodyEnd, BodyKeyed: v.BodyKeyed, Called: slices.ContainsFunc(v.Records, Record.RunsOrWaits)}}
	for _, s := range slices.Backward(v.Past) {
		out = append(out, s)
	}
	return out
}

// atStretch is the run with the calls and children of its stretch s as the
// current ones.
func (v View) atStretch(s Stretch) View {
	v.Instance, v.Generation, v.Attempt, v.Records, v.Children = s.Instance, s.Generation, s.Attempt, s.Records, s.Children
	return v
}
