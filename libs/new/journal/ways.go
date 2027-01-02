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
	// Reset is a reset of the refused run (ForwardError.Run) that is allowed;
	// nil: the way is no reset. No compensation is in its way, but it can still
	// ask about children that stand, as every reset does (NextKey).
	Reset  *ResetRequest
	Resume bool // resume the run, on code whose path makes the lost compensation again
	NewRun bool // start a new run in the place of the refused one
	// Unless is the run above: once it took the end of the refused run, the way
	// is closed. "": nothing closes it.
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
	if options := req.requestOptions(nil); options != "" {
		text += " with " + options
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
		up, err := v.Above(read)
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
		default:
			e.State = s.state()
		}
		switch {
		case s.Gone, s.Live:
		case s.Pruned:
			e.Key = fmt.Sprintf("generation %d, pruned", s.Generation)
		case s.Body():
			e.Key = CallName(s.Generations, s.Generation, FromBody)
		default:
			e.Key = CallName(s.Generations, s.Generation, s.Record.Key)
		}
		if id := string(s.Run) + "/" + s.effect; s.effect != "" { // tries under one key with one action are one effect, and have one word
			if s.Body() { // each attempt of a body has its own, so one with another word is told too
				id += "/" + string(s.Word)
			}
			if i, ok := told[id]; ok { // an older one that is done settles that it happened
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

// waysForward are the ways on from a refusal, each only where it is true. f is
// the family of the run.
func (b goingBack) waysForward(f family) ([]Way, error) {
	taken, unless, err := b.v.endTaken(b.read)
	if err != nil {
		return nil, err
	}
	var out []Way
	for _, u := range b.v.ofGeneration(b.v.Instance) {
		if u.state == UndoneDone {
			continue
		}
		w, ok, err := b.wayToRepeat(u, taken)
		if err != nil {
			return nil, err
		}
		if ok {
			if w.Reset != nil || w.Resume {
				w = w.unlessTaken(unless)
			}
			out = append(out, w)
		}
	}
	if !taken {
		after, err := b.resetAfterLast()
		if err != nil {
			return nil, err
		}
		if after != nil {
			out = append(out, newResetWay(*after, "was made after the last compensation").unlessTaken(unless))
		}
	}
	return append(uniqueTexts(out), b.newRunAdvice(f)), nil
}

// wayToRepeat is the way that asks once more for a compensation nobody knows
// about, false when there is none. taken says that the run above took the run's
// end.
func (b goingBack) wayToRepeat(u compensation, taken bool) (Way, bool, error) {
	v := b.v
	asks := func(r Record) bool { // at whichever place, and also when it sent nothing this time
		return r.Kind == u.Kind && v.standIn(v.Instance, r).requestName() == u.requestName()
	}
	if i := slices.IndexFunc(b.calls, asks); i >= 0 {
		if taken {
			return Way{}, false, nil
		}
		reset, err := b.resetFrom(b.calls[i])
		if reset == nil || err != nil {
			return Way{}, false, err
		}
		return newResetWay(*reset, "sends it again under its own key"), true, nil
	}
	if _, holds := v.UndoHolds(); holds || v.Status == RunDone || v.Status == RunCancelled || taken { // after an undo it is not resumed
		return Way{}, false, nil
	}
	if bare, err := v.whyNotRepeatable(b.read, u); bare.Text != "" || err != nil {
		return Way{}, false, err
	}
	if v.Status == RunFailed || v.Status == RunChanged {
		above, err := b.blockersAbove()
		if err != nil || len(above.why) > 0 { // a resume would be refused for it
			return Way{}, false, err
		}
		return Way{Resume: true, Text: fmt.Sprintf("resume the run on code whose path makes %s again", u.Key)}, true, nil
	}
	return Way{Text: fmt.Sprintf("let the run go on: it stops unless its path makes %s again", u.Key)}, true, nil
}

// resetAfterLast is the reset from the first call after the last compensation
// that allows one, nil when none does.
func (b goingBack) resetAfterLast() (*ResetRequest, error) {
	var last int64
	for _, r := range b.calls {
		if r.triesToUndo() {
			last = max(last, r.Seq)
		}
	}
	for _, r := range b.calls {
		if r.Seq <= last || last == 0 || !r.RunsOrWaits() {
			continue
		}
		if reset, err := b.resetFrom(r); reset != nil || err != nil {
			return reset, err
		}
	}
	return nil, nil
}

// resetFrom is a reset from call r, nil when it is not allowed, or is the one
// that was refused. KeepDone and DropSignals are as in the refused request:
// without KeepDone the reset would start done children again, and would be
// refused for one that gave something back. What stands in the children is not
// asked here (refuseQuestions).
func (b goingBack) resetFrom(r Record) (*ResetRequest, error) {
	if r.Key == b.from.Key && r.Seq == b.from.Seq {
		return nil, nil
	}
	if len(b.v.Undone.held(b.v.Declines)) > 0 { // without a new key for each call that undo gave back it is refused (checkUndone)
		return nil, nil
	}
	b.from, b.next = r, nil
	found, err := b.blockers()
	if err != nil || len(found.why) > 0 {
		return nil, err
	}
	return &ResetRequest{From: r.Key, KeepDone: b.keepDone, DropSignals: b.dropSignals}, nil
}

// startedBy is the call of the run above that waits for this run's end.
type startedBy struct {
	run  View
	call Record
	at   Address
}

// callAbove is the call that started v, when it can still take v's end; nil when
// nobody will: there is no run above, it is gone or cancelled, or it made the call
// anew since.
func (v View) callAbove(read ReadRun) (*startedBy, error) {
	if v.Parent == nil || read == nil {
		return nil, nil
	}
	up, err := v.Above(read)
	if errors.Is(err, ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	a, ok := ParseAddress(v.Parent.Address)
	call := up.stretches()[0].record(a.Key)
	if up.Status == RunCancelled || !ok || a.Instance != up.Instance || call.Attempt != a.Attempt {
		return nil, nil
	}
	return &startedBy{run: up, call: call, at: a}, nil
}

// endTaken reports whether the run above v took v's end, so v is not reset or
// resumed alone. Of an item of a Spawn only the write may know it: unless is then the
// run above.
func (v View) endTaken(read ReadRun) (taken bool, unless RunID, err error) {
	up, err := v.callAbove(read)
	switch {
	case err != nil || up == nil:
		return false, "", err
	case up.tookEndOf(v, false):
		return true, "", nil
	case v.Parent.Size > 0:
		return false, up.run.Run, nil
	}
	return false, "", nil
}

// handedOver refuses a reset of a child alone when the run above it took its end,
// as takeBack does in the write.
func (v View) handedOver(read ReadRun) error {
	above, err := v.callAbove(read)
	if err != nil || above == nil || !above.tookEndOf(v, false) {
		return err
	}
	return tookEnd(above.run.Run, v.Run, above.at.Key)
}

// tookEndOf reports whether the run above took the end that child, which its call started,
// sent last. The plan of a reset asks it, and the write that withdraws the end. A group whose
// every item ended was taken as a whole, since the signal that says so was sent: isSealed is
// what the write knows of that besides.
func (s startedBy) tookEndOf(child View, isSealed bool) bool {
	isItem := child.Parent.Size > 0
	signal, kind := s.at.EndSignal(), "end"
	if isItem {
		signal, kind = s.at.EndedSignal(), "ended"
	}
	if isItem && isSealed || !isItem && s.call.Finished() {
		return true
	}
	from := s.at.deliveryFrom(kind, child.Run, child.Instance, child.Attempt)
	return slices.ContainsFunc(s.run.Records, func(r Record) bool {
		switch {
		case r.Kind != KindSignal:
			return false
		case isItem && r.ID == s.at.GroupSignal():
			return true
		}
		return r.ID == signal && r.DeliveryID == from &&
			slices.ContainsFunc(s.run.Records, func(by Record) bool { return by.Took == r.Key })
	})
}

// tookEnd refuses a change of a child alone whose end its parent has.
func tookEnd(parent, child RunID, call string) error {
	return fmt.Errorf("%w: run %s took the end of child %s at %s: reset the parent from %s instead", ErrMisuse, parent, child, call, call)
}

// newRunAdvice is the way on that is always there, and its price. What still stands can also
// be given back: that is how a run that stopped in the middle of giving back is finished when
// no reset can do it, as with a child of a Spawn whose siblings have ended.
func (c forwardCheck) newRunAdvice(f family) Way {
	w, top := Way{NewRun: true}, f.top
	var stands, runs, gives, half, unsure, undone []effectName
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
		case EffectUndoBegan:
			undone = append(undone, names[i])
		case EffectGivenBack, EffectGone: // nothing to do about it, or nobody can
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
	if top.Run != c.v.Run {
		w.Runs = union(w.Runs, []RunID{top.Run})
		one = "run " + string(top.Run)
		s += " in the place of " + one
	}
	if c.inline {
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
	if len(undone) > 0 {
		first = append(first, "see with undo.Plan what an undo gave back of "+list(undone))
	}
	switch {
	case c.inline:
	case top.Key != "" && top.Status.isLive(): // after a cancel between two tries nobody knows what the call did
		first = append(first, "let "+one+" end, or cancel it if you cannot wait: it holds the key "+top.Key)
	case top.Key != "" && !top.Status.Ended():
		first = append(first, "cancel "+one+", which holds the key "+top.Key)
	case top.Status.isLive():
		first = append(first, "let "+one+" end, or cancel it if you cannot wait")
	}
	if len(runs) > 0 {
		first = append(first, "let end what still runs, or cancel it if you cannot wait: "+list(runs))
	}
	if len(first) > 0 {
		s += ", but first " + strings.Join(first, ", then ")
	}
	if len(stands) > 0 {
		s += "; a new run sends again what still stands, or may: " + list(stands)
		if top.Parent == nil && !top.GivesBack() && !top.Dry { // undo.Run refuses a run whose parent is gone
			s += ". To give that back instead, call undo.Run on " + one + ": it passes over what was given back, and asks about what nobody knows"
		}
	}
	w.Text = s
	return w
}
