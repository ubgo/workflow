package journal

import (
	"errors"
	"slices"
)

// This file is the one answer to "what of a run stands or may" (design 4.7,
// "What may stand"): View.Stands reads one run, and standing walks from it to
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
	// GivenBack: every compensation of it is known done, and no operator said
	// since that it stands.
	GivenBack bool
	// Reached: a later attempt made the same request again, or ran the same
	// body to where it had its effect.
	Reached bool
	Pruned  bool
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
			x.Record, x.Done, x.GivenBack = r, r.Status == StatusDone, r.givenBack(s)
			x.Reached = r.Request != "" && later[r.Request]
			out = append(out, x)
		}
		if end := s.Trace(); end == BodyDone || end == BodyUnknown && !(s.BodyKeyed && no[s.BodyKey]) {
			x := at
			x.Done, x.Reached = end == BodyDone, !bodies.missed(s)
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
// it is known done, and no operator said since that it stands.
func (r Record) givenBack(s Stretch) bool {
	u, undone := undoneBy(r, s.Records, s.Attempt)
	return undone && !u.unknown()
}

// stoodAgain reports whether the run gave the effect back itself and an operator
// said since that it stands. The run's caller never heard of it, so what undid
// the call gave back something else.
func (r Record) stoodAgain() bool {
	return slices.ContainsFunc(r.Compensation, func(m Compensation) bool { return m.Outcome == UndoneSettled && m.Was == UndoneDone })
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

// standing is one Stand of a run or of a run below it, or a run there that may
// still act (Live) or cannot be read (Gone).
type standing struct {
	Stand
	Run        RunID
	At         string // the path of calls to the run, as people name it
	Of         int    // how many generations the run had, so its names say which
	Live, Gone bool
	// Spoken: a compensation above it speaks for it, or it was given back. It
	// never does for a run that may still act.
	Spoken bool
}

// standings calls yield for all that stands or may in the run, named at, and in
// every run below it. spoken says that a compensation speaks for what the run's
// last attempt did, in every generation; it then speaks for the last attempt of
// each run that attempt called too, and for nothing older, nor for an effect that
// stood again (stoodAgain), nor for what is below such a call.
//
// A compensating call, and what is below it, is judged with the effect it
// undid: it is never yielded.
func standings(read ReadRun, run RunID, at string, spoken bool, yield func(standing) error) error {
	v, err := read(run)
	if errors.Is(err, ErrNotFound) {
		return yield(standing{Run: run, At: at, Gone: true})
	}
	if err != nil {
		return err
	}
	if v.Status.live() {
		if err := yield(standing{Run: run, At: at, Live: true}); err != nil {
			return err
		}
	}
	for _, s := range v.Stands() {
		r := s.Record
		if r.Kind == KindCall || r.Kind == KindSpawn || r.Compensates != "" {
			continue
		}
		if err := yield(standing{Stand: s, Run: run, At: at, Of: v.Generation, Spoken: s.GivenBack || spoken && s.Attempt == v.Attempt && !r.stoodAgain()}); err != nil {
			return err
		}
	}
	seen := map[RunID]bool{}
	for _, s := range v.stretches() { // the newest call of a run is the one its last attempt belongs to
		for _, l := range slices.Backward(s.Children) {
			if seen[l.Run] {
				continue
			}
			seen[l.Run] = true
			r := Record{Key: l.Record}
			if i := slices.IndexFunc(s.Records, func(r Record) bool { return r.Key == l.Record }); i >= 0 {
				r = s.Records[i]
			}
			if r.Compensates != "" {
				continue
			}
			name := at + "/" + place(v.Generation, s.Generation, r.Key)
			if r.Kind == KindSpawn {
				name += "/" + shortItem(v.as(s).links(r), l.Identity)
			}
			below := spoken && s.Attempt == v.Attempt && !r.stoodAgain() || r.givenBack(s)
			if err := standings(read, l.Run, name, below, yield); err != nil {
				return err
			}
		}
	}
	return nil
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

// as is the run as its stretch s saw its children.
func (v View) as(s Stretch) View {
	v.Instance, v.Children = s.Instance, s.Children
	return v
}
