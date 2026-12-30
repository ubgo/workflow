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
	no := map[string]bool{}    // the keys whose latest answer was no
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
		key := func(r Record) string { return WithDecline(r.Request, s.Declines[r.Request]) }
		for _, r := range s.Records {
			if r.matched() && r.Declined() {
				no[key(r)] = true
			}
		}
		for _, r := range s.Records {
			unknown := r.Unknown() && !(r.matched() && no[key(r)])
			if !r.isEffect() && r.Kind != KindSpawn || r.noEffect() || r.Status != StatusDone && !unknown {
				continue
			}
			x := at
			x.Record, x.Done, x.GivenBack = r, r.Status == StatusDone, v.givenBack(r, s)
			x.Reached = r.Request != "" && later[r.Request]
			if r.matched() {
				x.sent = key(r)
			}
			out = append(out, x)
		}
		if end := s.Trace(); end == BodyDone || end == BodyUnknown && !(s.BodyKeyed && no[s.BodyKey]) {
			x := at
			x.Done, x.Reached = end == BodyDone, !bodies.missed(s)
			if s.BodyKeyed {
				x.sent = s.BodyKey
			}
			out = append(out, x)
		}
		for _, r := range s.Records {
			later[r.Request] = true
		}
		if s.BodyEnd == BodyNo {
			no[s.BodyKey] = true
		}
		bodies.add(s.BodyKey, s.BodyEnd, s.Called)
	}
	return out
}

// givenBack reports whether an effect of a stretch was: every compensation of
// it is known done.
func (v View) givenBack(r Record, s Stretch) bool {
	w := v.word(r, s)
	return w.said && !w.unsure
}

// matched reports whether the call sent a key that a later answer can be
// matched by: a child's key is matched by its store, always.
func (r Record) matched() bool { return r.Request != "" && (r.Keyed || r.Kind == KindCall) }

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

// missed reports whether no later attempt reached the work of a stretch's
// body: a body that began and failed before it sent anything reaches nothing.
func (b reachedBodies) missed(s Stretch) bool {
	later := b[s.BodyKey]
	return !later.done && (s.Trace() == BodyDone || !later.called)
}

// live reports whether a run may still act.
func (s RunStatus) live() bool {
	return s == RunQueued || s == RunRunning || s == RunWaiting || s == RunChanged
}

// word is a compensation that may speak for what a call did (design 4.7, "What
// a word speaks for"). The zero word speaks for nothing.
type word struct {
	said   bool
	given  time.Time // when it was first made; of several, the last of them
	from   time.Time // of several, when the first of them was
	unsure bool      // nobody knows whether it did its work
	always bool      // the run is itself one that undid something, so it is judged with that
	by     string    // the call that says it
	last   string    // the call that was made at given
}

// word is what the compensations of effect r, a record of stretch s, say.
func (v View) word(r Record, s Stretch) (w word) {
	for _, u := range v.undoneBy(r, s) {
		if !w.said || u.first.After(w.given) {
			w.given, w.last = u.first, place(v.Generation, u.where, u.Key)
		}
		if !w.said || u.first.Before(w.from) {
			w.from = u.first
		}
		if !w.said || u.state == UndoneUnknown && !w.unsure {
			w.by = place(v.Generation, u.where, u.Key)
		}
		w.said, w.unsure = true, w.unsure || u.state == UndoneUnknown
	}
	return w
}

// speaksFor reports whether it may speak for a run: one that ended before the
// word was given, so nothing of it changed since.
func (w word) speaksFor(v View) bool {
	return w.always || w.said && v.Status != RunRunning && !v.LastPass.After(w.given)
}

// about is the word about what the run itself did, of which it speaks. When the
// run was at it between two compensations, only the later can have given that
// back, and nobody can say whether it did.
func (w word) about(v View) word {
	if w.said && !w.always && v.LastPass.After(w.from) {
		w.unsure, w.by = true, w.last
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
	// Word is what the compensation that speaks for it did, its own or one of a
	// call above: UndoneDone (it was given back), UndoneUnknown (nobody knows),
	// or "" when none speaks for it.
	Word Undone
	By   string // the call that is that compensation, by its path; "" without a Word

	running bool // Live, and a pass has it
}

// Standings calls yield for all that stands or may in the run and in every run
// below it (design 4.7, "What may stand"), the run's own first. A compensation of
// a call speaks for what the last attempt of its child did, in every generation,
// and for the last attempt of each run that attempt called too: only of runs that
// ended before it was made, and never for an effect that its own run tried to
// give back.
//
// A compensating call, and what is below it, is judged with the effect it undid:
// it is never yielded.
func Standings(read ReadRun, run RunID, yield func(Standing) error) error {
	return standings(read, run, "", word{}, false, yield)
}

// standings is Standings for a run named at, of which the word above it speaks.
// stops says that the run is asked to stop with what is above it.
func standings(read ReadRun, run RunID, at string, above word, stops bool, yield func(Standing) error) error {
	v, err := read(run)
	if errors.Is(err, ErrNotFound) {
		return yield(Standing{Run: run, Path: at, Gone: true})
	}
	if err != nil {
		return err
	}
	stops = stops || v.CancelAsked
	if v.Status.live() {
		if err := yield(Standing{Run: run, Path: at, Live: true, Stopping: stops, running: v.Status == RunRunning}); err != nil {
			return err
		}
	}
	if !above.speaksFor(v) {
		above = word{}
	}
	over := func(r Record, s Stretch, above word) word { // what speaks for a call of the run
		last := s.Attempt == v.Attempt
		switch {
		case last && above.always:
			return above
		case v.tried(r, s):
			w := v.word(r, s)
			if w.said && at != "" {
				w.by, w.last = at+"/"+w.by, at+"/"+w.last
			}
			return w
		case last:
			return above
		}
		return word{}
	}
	for _, s := range v.Stands() {
		r := s.Record
		if r.Kind == KindCall || r.Kind == KindSpawn || r.Compensates != "" {
			continue
		}
		x := Standing{Stand: s, Run: run, Path: at, Generations: v.Generation}
		switch w := over(r, v.part(s.Generation, s.Attempt), above.about(v)); {
		case w.unsure:
			x.Word, x.By = UndoneUnknown, w.by
		case w.said:
			x.Word, x.By = UndoneDone, w.by
		}
		if err := yield(x); err != nil {
			return err
		}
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
			if err := standings(read, l.Run, v.pathTo(at, s, l), over(r, s, above), stops && i == 0 && !v.Status.Ended() && !l.Detached, yield); err != nil {
				return err
			}
		}
	}
	return nil
}

// pathTo is the path to child l of stretch s, of a run at the path at.
func (v View) pathTo(at string, s Stretch, l ChildLink) string {
	r := s.record(l.Record)
	name := place(v.Generation, s.Generation, r.Key)
	if r.Kind == KindSpawn {
		name += "/" + shortItem(v.as(s).links(r), l.Identity)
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

// tried reports whether the run itself made a compensation of effect r, a record
// of its stretch s, whatever became of it. What it counted as given back its
// caller did not hear of, so no word of the caller is about it.
func (v View) tried(r Record, s Stretch) bool {
	return slices.ContainsFunc(v.stretches(), func(x Stretch) bool {
		return x.Instance == s.Instance && r.Attempt <= x.Attempt && x.Attempt <= s.Attempt &&
			slices.ContainsFunc(x.Records, func(c Record) bool { return c.Compensates == r.Key && r.Key != "" })
	})
}

// part is the stretch of one attempt in one generation.
func (v View) part(generation, attempt int) Stretch {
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

// as is the run as its stretch s saw its calls and their children.
func (v View) as(s Stretch) View {
	v.Instance, v.Generation, v.Attempt, v.Records, v.Children = s.Instance, s.Generation, s.Attempt, s.Records, s.Children
	return v
}
