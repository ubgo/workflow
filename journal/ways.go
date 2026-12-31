package journal

import (
	"errors"
	"fmt"
	"slices"
	"strings"
)

// Way is one way on from a refusal, for a person in Text and for a program in
// the other fields. When Reset, Resume and NewRun are all unset, the run is still
// going: the way is to let it go on.
type Way struct {
	// Reset is a reset of the run that is allowed (ForwardError.Run); nil: the
	// way is none.
	Reset  *ResetRequest
	Resume bool // resume the run, on code whose path makes the lost compensation again
	NewRun bool // start a new run in the place of the refused one
	// Unless closes the way when this run already took the end of the refused
	// one; "": nothing closes it.
	Unless RunID
	// Runs are the runs that Text names by their ids. A host that hides runs
	// shows Text only to somebody who may see every one of them.
	Runs []RunID
	Text string // the way in words
}

// String is the way in words.
func (w Way) String() string { return w.Text }

// newResetWay is the way of a reset, with what the reset does in words.
func newResetWay(req ResetRequest, does string) Way {
	text := "reset from " + req.From
	if req.KeepDone {
		text += " with KeepDone"
	}
	return Way{Reset: &req, Text: text + ", which " + does}
}

// unlessTaken is the way, closed when the run by took the end of the refused run.
// With by "" nothing closes it.
func (w Way) unlessTaken(by RunID) Way {
	if by == "" {
		return w
	}
	w.Unless = by
	w.Runs = union(w.Runs, []RunID{by})
	w.Text += fmt.Sprintf(", unless run %s took the end of this one", by)
	return w
}

// family is the run at the top of a family of runs, and all that this run and
// every run below it did.
type family struct {
	top     View
	effects []Effect
}

// family reads the family that v is part of.
func (v View) family(read ReadRun) (f family, err error) {
	if f.top, err = v.top(read); err == nil {
		f.effects, err = v.effects(f.top.Run, read)
	}
	return f, err
}

// top is the run at the top of the family v is in, the highest that can still be
// read.
func (v View) top(read ReadRun) (View, error) {
	for v.Parent != nil && read != nil {
		up, err := read(v.Parent.Run)
		if errors.Is(err, ErrNotFound) {
			break
		}
		if err != nil {
			return v, err
		}
		v = up
	}
	return v, nil
}

// effects are all that run top, which v is or is below, and every run below it
// did, or may have, and whether it was given back.
func (v View) effects(top RunID, read ReadRun) ([]Effect, error) {
	var out []Effect
	root := func(id RunID) (View, error) {
		if id == v.Run {
			return v, nil
		}
		return read(id)
	}
	told := map[string]int{}
	err := Standings(root, top, func(s Standing) error {
		e := Effect{Run: s.Run, Path: s.Path, Attempt: s.Attempt, By: s.By}
		switch {
		case s.Gone:
			e.State = EffectGone
		case s.Live && s.Run == top: // the run a new one takes the place of: the way on says to cancel it
			return nil
		case s.Live:
			e.State = EffectRuns
		case s.Word == UndoneDone:
			e.State = EffectGivenBack
		case s.Word == UndoneUnknown:
			e.State = EffectMayBeGivenBack
		case s.Done:
			e.State = EffectStands
		default:
			e.State = EffectMayStand
		}
		switch {
		case s.Gone, s.Live:
		case s.Pruned:
			e.Key = fmt.Sprintf("generation %d, pruned", s.Generation)
		case s.Body():
			e.Key = callName(s.Generations, s.Generation, FromBody)
		default:
			e.Key = callName(s.Generations, s.Generation, s.Record.Key)
		}
		if id := string(s.Run) + "/" + s.sent; s.sent != "" { // tries under one key are one effect
			if i, ok := told[id]; ok { // the newest says it, and an older one that is done settles that it happened
				if out[i].State == EffectMayStand && e.State == EffectStands {
					out[i].State = EffectStands
				}
				return nil
			}
			told[id] = len(out)
		}
		out = append(out, e)
		return nil
	})
	if err != nil {
		return nil, err
	}
	// What a compensation did is told with the effect it undid, but its run may
	// still be at it.
	for x, err := range ReadRun(root).family(top, "") {
		if err != nil {
			return out, err
		}
		if x.Gone || !x.Status.isLive() || !x.Parent.isUndoing() || x.Run == top {
			continue
		}
		state := EffectGivesBack
		if x.Status == RunChanged {
			state = EffectHalfGivenBack
		}
		out = append(out, Effect{Run: x.Run, Path: x.Path, Attempt: x.Attempt, State: state})
	}
	return out, nil
}

// waysForward are the ways on from a refusal, each only where it is true.
func (p *ResetPlan) waysForward(v View, f family, calls []Record, x Record, read ReadRun) ([]Way, error) {
	var out []Way
	var last int64
	for _, r := range calls {
		if r.Compensates != "" {
			last = max(last, r.Seq)
		}
	}
	taken, unless, err := v.endTaken(read)
	if err != nil {
		return nil, err
	}
	// open is a reset from r, nil when it is not allowed. A KeepDone that the
	// refused request had is part of the look and of the answer: whoever reset
	// without it would be refused where a child that gave something back is in
	// the way, and would start a done child again where none is.
	open := func(r Record) (*ResetRequest, error) {
		if taken || r.Key == x.Key && r.Seq == p.fromSeq {
			return nil, nil
		}
		req := ResetRequest{From: r.Key, KeepDone: p.req.KeepDone}
		q := &ResetPlan{req: req}
		why, err := q.blockers(v, calls, r.Seq, r, nil, read)
		if err != nil || len(why) > 0 {
			return nil, err
		}
		return &req, nil
	}
	for _, u := range v.ofGeneration(v.Instance) {
		i := slices.IndexFunc(calls, func(r Record) bool { return r.Key == u.Key && r.requestName() == u.requestName() })
		switch {
		case u.state == UndoneDone:
		case i >= 0:
			reset, err := open(calls[i])
			if err != nil {
				return nil, err
			}
			if reset != nil {
				out = append(out, newResetWay(*reset, "sends it again under its own key").unlessTaken(unless))
			}
		case v.Status != RunDone && v.Status != RunCancelled && !taken:
			if bare, err := v.whyNotRepeatable(read, u); err != nil {
				return nil, err
			} else if bare.Text == "" {
				if v.Status == RunFailed || v.Status == RunChanged {
					w := Way{Resume: true, Text: fmt.Sprintf("resume the run on code whose path makes %s again", u.Key)}
					out = append(out, w.unlessTaken(unless))
				} else {
					out = append(out, Way{Text: fmt.Sprintf("let the run go on: it stops unless its path makes %s again", u.Key)})
				}
			}
		}
	}
	for _, r := range calls {
		if r.Seq <= last || last == 0 || !r.RunsOrWaits() {
			continue
		}
		reset, err := open(r)
		if err != nil {
			return nil, err
		}
		if reset != nil {
			out = append(out, newResetWay(*reset, "was made after the last compensation").unlessTaken(unless))
			break
		}
	}
	return append(uniqueTexts(out), p.newRunAdvice(v, f)), nil
}

// endTaken reports whether the run above v took v's end, so v is not reset or
// resumed alone. Whether it took the end of an item of a Spawn is known only when
// that is asked: unless is then the run above.
func (v View) endTaken(read ReadRun) (taken bool, unless RunID, err error) {
	if v.Parent == nil || read == nil {
		return false, "", nil
	}
	up, err := read(v.Parent.Run)
	if errors.Is(err, ErrNotFound) {
		return false, "", nil
	}
	if err != nil {
		return false, "", err
	}
	a, ok := ParseAddress(v.Parent.Address)
	switch {
	case up.Status == RunCancelled || !ok || a.Instance != up.Instance || up.stretches()[0].record(a.Key).Attempt != a.Attempt:
		return false, "", nil
	case v.Parent.Size > 0:
		return false, up.Run, nil
	}
	return up.stretches()[0].record(a.Key).Finished(), "", nil
}

// newRunAdvice is the way on that is always there, and its price.
func (p *ResetPlan) newRunAdvice(v View, f family) Way {
	w, top := Way{NewRun: true}, f.top
	var stands, runs, gives, half, unsure []effectName
	names := effectNames(f.effects)
	for i, e := range f.effects {
		if e.State == EffectMayBeGivenBack {
			unsure = append(unsure, names[i])
		}
		switch e.State {
		case EffectStands, EffectMayStand, EffectMayBeGivenBack:
			stands = append(stands, names[i])
		case EffectRuns:
			runs = append(runs, names[i])
		case EffectGivesBack:
			gives = append(gives, names[i])
		case EffectHalfGivenBack:
			half = append(half, names[i])
		}
	}
	list := func(of []effectName) string { // in words, and the runs they name into w.Runs
		var texts []string
		for i, x := range of {
			texts = append(texts, x.text)
			if i < mostNamed && x.run != "" {
				w.Runs = union(w.Runs, []RunID{x.run})
			}
		}
		return joinSome(texts, ", ")
	}
	s, one := "start a new run", "this one"
	if top.Run != v.Run {
		w.Runs = append(w.Runs, top.Run)
		one = "run " + string(top.Run)
		s += " in the place of " + one
	}
	if p.req.Inline {
		s += ", with a new RunIDOf"
	}
	var first []string  // in the order in which they are safe
	if len(gives) > 0 { // a cancel, also of the run above it, would leave it half done
		first = append(first, "let this end, which still gives something back: "+list(gives))
	}
	if len(half) > 0 {
		first = append(first, "finish by hand, or on code that fits its history, what stopped before it had given something back: "+list(half))
	}
	if len(unsure) > 0 {
		first = append(first, "ask the provider what became of "+list(unsure))
	}
	switch {
	case p.req.Inline:
	case top.Key != "" && !top.Status.Ended():
		first = append(first, "cancel "+one+", which holds the key "+top.Key)
	case top.Status.isLive():
		first = append(first, "cancel "+one+", which has not ended")
	}
	if len(runs) > 0 {
		first = append(first, "cancel what still runs: "+list(runs))
	}
	if len(first) > 0 {
		s += ", but first " + strings.Join(first, ", then ")
	}
	if len(stands) > 0 {
		s += "; a new run sends again what still stands, or may: " + list(stands)
	}
	w.Text = s
	return w
}
