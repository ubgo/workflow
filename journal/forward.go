package journal

import (
	"errors"
	"fmt"
	"iter"
	"slices"
	"strings"
)

// This file is the forward rule: after a compensation a run only goes
// forward. A reset never goes back over a compensation that is done, or may
// be, except to ask for one that nobody knows about once more, under its own key. No
// effect says so itself: it is read from the history each time. The plan of a reset, a
// resume and the write that starts a child ask it here.

// EffectState is what is known of one effect in the list of a ForwardError.
type EffectState string

const (
	EffectStands         EffectState = "stands"                                                // it is done, and nothing gave it back
	EffectMayStand       EffectState = "may stand"                                             // nobody knows whether it was done, and nothing gave it back
	EffectGivenBack      EffectState = "given back"                                            // a compensation of it is done
	EffectMayBeGivenBack EffectState = "may have been given back"                              // a compensation of it was made, and nobody knows whether it worked
	EffectUndoBegan      EffectState = "may have been given back by an undo (undo.Plan tells)" // an undo began, and the run does not know what came of it
	EffectRuns           EffectState = "still runs"                                            // a run that may still act
	EffectGivesBack      EffectState = "still runs, to give something back"                    // a run of a compensation that has not ended
	EffectHalfGivenBack  EffectState = "stopped before it had given something back"            // one that stopped as changed: it goes on only on code that fits
	EffectGone           EffectState = "gone"                                                  // a run nobody can read any more
)

// Effect is one thing a run, or a run below it, did or may have done, or, with
// EffectRuns, EffectGivesBack, EffectHalfGivenBack and EffectGone, a whole run
// there.
type Effect struct {
	Run  RunID  // the run that did it, or that the state is about
	Path string // the calls that lead to the run; "" for the run itself
	// Key is the call, with its generation when the run had several; "~body"
	// for the work of a body that saved no call; "" for a whole run.
	Key string
	// Attempt is the attempt of the run whose history holds the call; 0 with
	// EffectRuns and EffectGone.
	Attempt int
	State   EffectState // what is known of it
	By      string      // the compensation that gives it its state, "" when none does
}

// Name is the effect as an operator reads it.
func (e Effect) Name() string {
	switch {
	case e.Path == "" && e.Key == "":
		return "run " + string(e.Run)
	case e.Path == "":
		return e.Key
	case e.Key == "":
		return e.Path + " (run " + string(e.Run) + ")"
	}
	return e.Path + "/" + e.Key
}

// String is the effect's name and what is known of it.
func (e Effect) String() string { return e.describeAs(e.Name()) }

// describeAs is the effect under a name, and what is known of it.
func (e Effect) describeAs(name string) string {
	s := name + " " + string(e.State)
	if e.By != "" {
		s += " by " + e.By
	}
	return s
}

// effectNames are the effects as an operator reads them. A call that was made
// under two keys has two effects, so their attempts tell them apart, and their
// runs where a new child took the place of one.
func effectNames(effects []Effect) []effectName {
	n, runs := map[string]int{}, map[string]RunID{}
	several := map[string]bool{}
	for _, e := range effects {
		k := e.Name()
		if n[k]++; n[k] > 1 && runs[k] != e.Run {
			several[k] = true
		}
		runs[k] = e.Run
	}
	out := make([]effectName, len(effects))
	for i, e := range effects {
		k := e.Name()
		x := effectName{text: k}
		if e.Key == "" {
			x.run = e.Run
		}
		switch {
		case several[k]:
			x.text += fmt.Sprintf(" (run %s, attempt %d)", e.Run, e.Attempt)
			x.run = e.Run
		case n[k] > 1:
			x.text += fmt.Sprintf(" (attempt %d)", e.Attempt)
		}
		out[i] = x
	}
	return out
}

// effectName is an effect as an operator reads it, and the run the text names,
// "" for none.
type effectName struct {
	text string
	run  RunID
}

// Blocker is one thing in the way of a reset or a start: most often a
// compensation that is done, or may be, and that the reset would go back over.
type Blocker struct {
	Text string // it in words
	// Runs are the runs that Text names by their ids. A host that hides runs
	// shows Text only to somebody who may see every one of them.
	Runs []RunID
}

// String is the blocker in words.
func (b Blocker) String() string { return b.Text }

// with is the blocker with more words after its own.
func (b Blocker) with(more string) Blocker {
	b.Text += more
	return b
}

// uniqueTexts are the reasons or ways without those that say the same as one
// before them.
func uniqueTexts[T fmt.Stringer](list []T) []T {
	var out []T
	said := map[string]bool{}
	for _, x := range list {
		if text := x.String(); !said[text] {
			said[text] = true
			out = append(out, x)
		}
	}
	return out
}

// textsOf are the words of each.
func textsOf[T fmt.Stringer](list []T) []string {
	out := make([]string, len(list))
	for i, x := range list {
		out[i] = x.String()
	}
	return out
}

// ForwardError refuses a reset, or stops a run, that would go back over a
// compensation, or build on what an undo may have given back (UndoMark). It matches ErrMisuse from a plan or a reset, and ErrUnsettled
// from the write that starts a child, whose run stops as changed.
type ForwardError struct {
	Run RunID     // the run that was asked about
	Why []Blocker // each compensation in the way
	// Top is the run at the top of its family, the highest that can still be
	// read: Run itself, unless a call started it.
	Top RunID
	// Effects are all that was done, was given back, still stands or still runs,
	// over Top and every run below it. There are none when an undo is in the way: undo.Plan
	// tells what became of them.
	Effects []Effect
	Ways    []Way // how to go on

	is error
}

// Unwrap is the sentinel it matches.
func (e *ForwardError) Unwrap() error { return e.is }

// Error names the compensations in the way, the effects and the ways on, the
// first twenty of a long list.
func (e *ForwardError) Error() string {
	s := fmt.Sprintf("%v: a run only goes forward once something of it was given back: %s", e.is, joinSome(textsOf(e.Why), "; "))
	if len(e.Effects) > 0 {
		all := make([]string, len(e.Effects))
		for i, name := range effectNames(e.Effects) {
			all[i] = e.Effects[i].describeAs(name.text)
		}
		who := "the run"
		if e.Top != e.Run {
			who = "run " + string(e.Top) + ", which it is part of,"
		}
		s += ". What " + who + " did: " + joinSome(all, ", ")
	}
	return s + ". Ways on: " + strings.Join(textsOf(e.Ways), "; or ")
}

// mostNamed is how many things a refusal names in one list.
const mostNamed = 20

// joinSome joins the first twenty of names, and says how many more there are.
func joinSome(names []string, sep string) string {
	if n := len(names) - mostNamed; n > 0 {
		return strings.Join(names[:mostNamed], sep) + fmt.Sprintf(" and %d more", n)
	}
	return strings.Join(names, sep)
}

// familyRun is a run that a walk over a family comes to.
type familyRun struct {
	View        // of a run that is Gone only the id
	Path string // the calls that lead to it
	Gone bool   // nobody can read it any more
}

// family yields a run, whose path is at, and then every run below it: those of
// every attempt and generation, and detached ones too. Each comes once, before
// the runs below it. An error ends the walk.
func (read ReadRun) family(run RunID, at string) iter.Seq2[familyRun, error] {
	return func(yield func(familyRun, error) bool) {
		seen := map[RunID]bool{}
		var walk func(run RunID, at string) (goOn bool)
		walk = func(run RunID, at string) bool {
			if seen[run] {
				return true
			}
			seen[run] = true
			v, err := read(run)
			if errors.Is(err, ErrNotFound) {
				return yield(familyRun{View: View{Run: run}, Path: at, Gone: true}, nil)
			}
			if err != nil {
				yield(familyRun{}, err)
				return false
			}
			if !yield(familyRun{View: v, Path: at}, nil) {
				return false
			}
			for _, s := range v.stretches() {
				for _, l := range s.Children {
					if !walk(l.Run, v.pathTo(at, s, l)) {
						return false
					}
				}
			}
			return true
		}
		walk(run, at)
	}
}

// findGivenBack names the first thing that a run, or one below it, gave back or
// may have. Its Text is "" when there is none.
func findGivenBack(read ReadRun, run RunID, at string) (Blocker, error) {
	for x, err := range read.family(run, at) {
		if err != nil {
			return Blocker{}, err
		}
		all := x.compensations(func(Record, Stretch) bool { return true })
		if len(all) > 0 {
			u := all[len(all)-1]
			text := fmt.Sprintf("%s/%s (run %s) %s %s", x.Path, CallName(x.highestGeneration(), u.where, u.Key), x.Run, u.verb(), u.Compensates)
			return Blocker{Text: text, Runs: []RunID{x.Run}}, nil
		}
		for _, s := range x.Past {
			if s.Pruned != nil && s.Pruned.GaveBack {
				text := fmt.Sprintf("generation %d of %s (run %s), which was pruned, gave something back, or may have", s.Generation, x.Path, x.Run)
				return Blocker{Text: text, Runs: []RunID{x.Run}}, nil
			}
		}
	}
	return Blocker{}, nil
}

// effectBelowWithoutKey names the first thing that a run, or one below it, did
// or may have done and that cannot be asked for again as the same thing: an
// effect without a key, or one of a later generation, since its key names that
// generation. Its Text is "" when there is none.
func effectBelowWithoutKey(read ReadRun, run RunID, at string) (Blocker, error) {
	for x, err := range read.family(run, at) {
		if err != nil {
			return Blocker{}, err
		}
		if x.Gone {
			return Blocker{Text: fmt.Sprintf("%s (run %s) is gone", x.Path, x.Run), Runs: []RunID{x.Run}}, nil
		}
		for _, s := range x.stretches() {
			why := x.effectWithoutKey(s)
			switch {
			case s.Pruned != nil && s.Pruned.Stood:
				return Blocker{Text: fmt.Sprintf("generation %d of %s was pruned", s.Generation, x.Path)}, nil
			case why != "":
				return Blocker{Text: x.Path + "/" + why}, nil
			case s.Instance != x.FirstInstance && x.mayHaveActed(s):
				return Blocker{Text: x.Path + " continued as new after it did something, and may ask for that in another generation, under another key"}, nil
			}
		}
	}
	return Blocker{}, nil
}

// mayHaveActed reports whether a call of stretch s, or its body, has an effect
// that stands or may, or there is a child whose call is not in it.
func (v View) mayHaveActed(s Stretch) bool {
	if end := s.Trace(); end == BodyDone || end == BodyUnknown {
		return true
	}
	return slices.ContainsFunc(s.Records, func(r Record) bool { return r.isStandingEffect() && !v.startedNone(r, s) }) ||
		slices.ContainsFunc(s.Children, func(l ChildLink) bool {
			return !slices.ContainsFunc(s.Records, func(r Record) bool { return r.Key == l.Record })
		})
}

// effectWithoutKey says which effect of a stretch is done, or may be, and has
// no key.
func (v View) effectWithoutKey(s Stretch) string {
	if end := s.Trace(); end != "" && end != BodyNo && !s.BodyKeyed {
		return FromBody + " never read its key"
	}
	if i := slices.IndexFunc(s.Records, Record.isEffectWithoutKey); i >= 0 {
		return s.Records[i].Key + " has no key"
	}
	return ""
}

// whyNotRepeatable says why a compensation nobody knows about is not made again:
// "" when it asks for the same thing once more.
func (v View) whyNotRepeatable(read ReadRun, u compensation) (Blocker, error) {
	switch {
	case u.Kind == KindDo && u.Keyed:
		return Blocker{}, nil
	case u.Kind != KindCall:
		return Blocker{Text: u.Key + " has no key"}, nil
	}
	for _, s := range v.stretches() {
		for _, l := range s.Children {
			if l.Record == u.Key && s.Instance == v.Instance {
				if what, err := effectBelowWithoutKey(read, l.Run, l.Record); what.Text != "" || err != nil {
					return what, err
				}
			}
		}
	}
	return Blocker{}, nil
}

// blocked is what is in the way of a run that would go back, and notes on what
// nobody can say about it.
type blocked struct {
	why   []Blocker
	notes []string
}

// blockers names every compensation that the reset would go back over, and then
// those of the runs above the run.
func (b goingBack) blockers() (blocked, error) {
	own, err := b.ownBlockers()
	if err != nil {
		return blocked{}, err
	}
	below, err := b.childBlockers()
	if err != nil {
		return blocked{}, err
	}
	above, err := b.blockersAbove()
	if err != nil {
		return blocked{}, err
	}
	why := append(append(own, below...), b.undoneAgain()...)
	if b.v.GivesBack() { // it undoes an effect above, and is not to do that twice
		bare, err := b.couldUndoTwice()
		if err != nil {
			return blocked{}, err
		}
		if bare.Text != "" {
			bare.Text = "this run is part of giving something back, and this reset could do it twice: " + bare.Text + ". Check the provider"
			why = append(why, bare)
		}
	}
	slices.Reverse(why)
	above.why = uniqueTexts(append(why, above.why...))
	return above, nil
}

// forwardCheck asks whether a run may act again after what it did, or what led to
// it, was given back. A plan, a start of a child and a resume each ask it.
type forwardCheck struct {
	v      View
	read   ReadRun // nil: the run has no other above or below it
	inline bool    // the ways on are for a caller of RunInline
}

// goingBack is the forwardCheck of one reset: the calls before from stay, the
// others are made again.
type goingBack struct {
	forwardCheck
	calls    []Record
	from     Record          // the call at the reset point; the zero Record: the start
	next     map[string]bool // the identities that get a new child
	keepDone bool            // a child that ended done and is asked for again is kept
	// dropSignals is as the refused reset asked for it: only the ways on read it.
	dropSignals bool
}

// hasKept reports whether a call that stays is one that is holds for.
func (b goingBack) hasKept(is func(Record) bool) bool {
	return slices.ContainsFunc(b.calls, func(r Record) bool { return r.Seq < b.from.Seq && is(r) })
}

// isKept reports whether the call with this key stays.
func (b goingBack) isKept(key string) bool {
	return b.hasKept(func(r Record) bool { return r.Key == key })
}

// ownBlockers names the compensations of the run's own generation in the way.
func (b goingBack) ownBlockers() (why []Blocker, err error) {
	for _, u := range b.v.ofGeneration(b.v.Instance) {
		forgets := !b.hasKept(func(r Record) bool { return r.Compensates == u.Compensates && r.requestName() == u.requestName() })
		say := func(what string, runs ...RunID) {
			by := u.Key
			if u.Attempt != b.v.Attempt {
				by = fmt.Sprintf("%s of attempt %d", u.Key, u.Attempt)
			}
			why = append(why, Blocker{Text: fmt.Sprintf("%s %s %s, and this reset would %s", by, u.verb(), u.Compensates, what), Runs: runs})
		}
		switch {
		case !b.isKept(u.Compensates):
			say("make " + u.Compensates + " again")
		case !forgets:
		case u.state == UndoneDone:
			say("give it back a second time or forget that it was")
		case b.from.Compensates == "" || b.from.hasNoEffect():
			say("forget that")
		default:
			bare, err := b.v.whyNotRepeatable(b.read, u)
			if err != nil {
				return nil, err
			}
			if bare.Text != "" {
				say("ask for it once more, which could give it back twice: "+bare.Text+". Check the provider", bare.Runs...)
			}
		}
	}
	return why, nil
}

// undoneAgain names what an undo run gave back that the reset would make again. A refund in
// a flow has the effect that it undid beside it (ownBlockers), and an undo run only its name.
func (b goingBack) undoneAgain() (why []Blocker) {
	if b.v.UndoOf == "" {
		return nil
	}
	for _, r := range b.calls {
		if r.Seq >= b.from.Seq && r.Status == StatusDone && r.isStandingEffect() {
			why = append(why, Blocker{Text: fmt.Sprintf("%s gave back what run %s did, and this reset would give it back a second time", r.Key, b.v.UndoOf)})
		}
	}
	return why
}

// asksFor reports whether a call that is made again asked for the child with this identity,
// at whichever place of the flow: an earlier attempt may have had it at the place of a call
// that stays.
func (b goingBack) asksFor(identity string) bool {
	return b.next[identity] || slices.ContainsFunc(b.calls, func(r Record) bool {
		return r.Seq >= b.from.Seq && r.Kind == KindCall && (r.Request == identity || r.isUnasked() && r.Meant == identity)
	})
}

// childBlockers names what the runs below gave back whose call is made again:
// those of every attempt of the generation, but for a child that ended done and
// is kept so.
func (b goingBack) childBlockers() (why []Blocker, err error) {
	for _, s := range b.v.stretches() {
		for _, l := range s.Children {
			moved := b.isKept(l.Record)
			if s.Instance != b.v.Instance || moved && !b.asksFor(l.Identity) {
				continue
			}
			if b.read == nil {
				return nil, fmt.Errorf("%w: a plan of a run with children needs a way to read them", ErrMisuse)
			}
			if b.keepDone && !b.next[l.Identity] {
				c, err := b.read(l.Run)
				if err != nil && !errors.Is(err, ErrNotFound) {
					return nil, err
				}
				if err == nil && c.Status == RunDone && c.isStartOf(b.v, l) { // nothing of it runs again
					continue
				}
			}
			what, err := findGivenBack(b.read, l.Run, b.v.pathTo("", s, l))
			if err != nil {
				return nil, err
			}
			if what.Text != "" {
				made := l.Record
				if moved {
					made += " of an earlier attempt"
				}
				why = append(why, what.with(", and this reset would make "+made+" again"))
			}
		}
	}
	return why, nil
}

// movedItems says of each item that an earlier attempt gave to a Spawn that stays, and whose
// child gave something back, that another Spawn with the same id, which is made again, cannot
// have it: the start of that child would be refused. Only the next attempt knows its list, so
// the plan does not refuse.
func (b goingBack) movedItems() (notes []string, err error) {
	if b.read == nil {
		return nil, nil
	}
	told := map[RunID]bool{} // two earlier attempts may both have had the item
	for _, s := range b.v.stretches() {
		for _, l := range s.Children {
			id, _, _ := strings.Cut(l.Record, "#")
			again := slices.IndexFunc(b.calls, func(r Record) bool { return r.Seq >= b.from.Seq && r.Kind == KindSpawn && r.ID == id })
			has := slices.ContainsFunc(b.v.Children, func(now ChildLink) bool { return now.Identity == l.Identity })
			if s.Instance != b.v.Instance || again < 0 || has || told[l.Run] || !b.isKept(l.Record) || b.asksFor(l.Identity) {
				continue
			}
			what, err := findGivenBack(b.read, l.Run, b.v.pathTo("", s, l))
			if err != nil {
				return nil, err
			}
			if told[l.Run] = true; what.Text != "" {
				notes = append(notes, fmt.Sprintf("%s: if %s asks for that item now, the start of its child is refused and the run stops", what.Text, b.calls[again].Key))
			}
		}
	}
	return notes, nil
}

// couldUndoTwice says what a run that is part of a compensation would do a
// second time with nothing to match it by. Its Text is "" when there is
// nothing: of its own work first, then of the runs below it.
func (b goingBack) couldUndoTwice() (bare Blocker, err error) {
	again := slices.DeleteFunc(slices.Clone(b.calls), func(r Record) bool { return r.Seq < b.from.Seq })
	if len(again) > 0 || len(b.calls) == 0 {
		now := b.v.stretches()[0]
		now.Records = again
		if len(b.calls) > 0 {
			now.BodyKey, now.BodyEnd = "", ""
		}
		if bare.Text = b.v.effectWithoutKey(now); bare.Text != "" {
			return bare, nil
		}
	}
	for _, s := range b.v.stretches() { // a call only an earlier attempt made may be made again too
		for _, l := range s.Children {
			if s.Instance != b.v.Instance || b.isKept(l.Record) {
				continue
			}
			if bare, err = effectBelowWithoutKey(b.read, l.Run, l.Record); bare.Text != "" || err != nil {
				return bare, err
			}
		}
	}
	return Blocker{}, nil
}

// blockersAbove names what a run above gave back, or may have, since it made the
// call that leads to this one: a child started again alone would act for an order
// that no longer counts, a parcel sent after the card was refunded. What was
// given back before that call its run knew of. A run that is itself part of a
// compensation is held to its own call alone: other things given back beside it
// are no reason to leave it half done. It refuses a run let go by a pruned
// generation, and one below it: the line above says what they came to, and that
// must stay so.
func (c forwardCheck) blockersAbove() (blocked, error) {
	var out blocked
	v, read := c.v, c.read
	part, below := v.GivesBack(), v.Run
	for v.Parent != nil {
		if v.LetGo { // what came of it is one line above, which nothing below may change any more
			return blocked{}, fmt.Errorf("%w: run %s is part of a generation of run %s that was pruned, and no longer starts again on its own: start a new run",
				ErrMisuse, below, v.Parent.Run)
		}
		at, named := ParseAddress(v.Parent.Address)
		if read == nil {
			return blocked{}, fmt.Errorf("%w: a plan of a child needs a way to read the run above it", ErrMisuse)
		}
		up, err := v.Above(read)
		if errors.Is(err, ErrNotFound) {
			note := fmt.Sprintf("run %s, which called %s, is gone: nobody can say whether it gave back what this run did", v.Parent.Run, v.Run)
			out.notes = append(out.notes, note)
			return out, nil
		}
		if err != nil {
			return blocked{}, err
		}
		for _, s := range up.stretches() {
			for _, l := range s.Children {
				if l.Run != v.Run {
					continue
				}
				call := s.record(l.Record)
				own := up.compensationsOf(call, s)
				for _, u := range own {
					text := fmt.Sprintf("%s of run %s, above this one, %s %s, which leads here", u.Key, up.Run, u.verb(), l.Record)
					out.why = append(out.why, Blocker{Text: text, Runs: []RunID{up.Run}})
				}
				if part || call.Compensates != "" || named && (at.Key != call.Key || at.Attempt != call.Attempt) {
					continue
				}
				for _, u := range up.ofGeneration(s.Instance) {
					before := u.firstSeq < call.Seq // no clock says it: one can be set back between the two
					said := slices.ContainsFunc(own, func(o compensation) bool { return o.Key == u.Key && o.requestName() == u.requestName() })
					if !before && !said {
						text := fmt.Sprintf("%s of run %s, above this one, %s %s after it made %s, which leads here", u.Key, up.Run, u.verb(), u.Compensates, l.Record)
						out.why = append(out.why, Blocker{Text: text, Runs: []RunID{up.Run}})
					}
				}
			}
		}
		v = up
	}
	return out, nil
}

// checkForwardOnly refuses the reset when a compensation is in its way. What the
// family of the run did goes into the plan when the run gave something back.
func (p *planner) checkForwardOnly(out *ResetPlan) error {
	b := goingBack{
		forwardCheck: forwardCheck{v: p.view, read: p.read, inline: p.req.Inline},
		calls:        p.calls,
		from:         p.from,
		next:         p.next,
		keepDone:     p.req.KeepDone,
		dropSignals:  p.req.DropSignals,
	}
	found, err := b.blockers()
	out.Notes = found.notes
	if err != nil {
		return err
	}
	if len(found.why) == 0 {
		moved, err := b.movedItems()
		if out.Notes = append(out.Notes, moved...); err != nil {
			return err
		}
	}
	if len(found.why) == 0 && len(p.view.ofGeneration(p.view.Instance)) == 0 {
		return nil
	}
	f, err := p.view.family(p.read)
	if out.Effects = f.effects; err != nil || len(found.why) == 0 {
		return err
	}
	ways, err := b.waysForward(f)
	if err != nil {
		return err
	}
	return f.refuseForward(p.view, ErrMisuse, found.why, ways)
}

// refuseForward is the refusal of a reset, a resume or a start that would go back
// over the compensations in why. It matches is, and ways are the ways on.
func (f family) refuseForward(v View, is error, why []Blocker, ways []Way) error {
	return &ForwardError{Run: v.Run, Why: why, Top: f.top.Run, Effects: f.effects, Ways: ways, is: is}
}

// checkForwardOnly stops the start of a child that would go back over a
// compensation: of the child itself, or of one that this call had under the same
// identity. The plan asked the same; since then the child may have given
// something back.
func (c *childStart) checkForwardOnly() error {
	read := readerOf(c.tx)
	v := c.parent.view()
	runs := v.runsFor(c.req.Parent.Identity)
	if c.st != nil && !slices.ContainsFunc(runs, func(m childRun) bool { return m.run == c.st.Run }) {
		runs = append(runs, childRun{run: c.st.Run})
	}
	var why []Blocker
	for _, m := range runs {
		what, err := findGivenBack(read, m.run, c.at.Key)
		if err != nil {
			return err
		}
		if what.Text != "" {
			why = append(why, what.with(", and "+c.at.Key+" is about to be made again"))
		}
		if !c.req.Parent.Undoing {
			continue
		}
		if what, err = effectBelowWithoutKey(read, m.run, c.at.Key); err != nil {
			return err
		}
		if what.Text != "" {
			what.Text = c.at.Key + " is part of giving something back, and made again it could do it twice: " + what.Text + ". Check the provider"
			why = append(why, what)
		}
	}
	if len(why) == 0 {
		return nil
	}
	f, err := v.family(read)
	if err != nil {
		return err
	}
	b := goingBack{
		forwardCheck: forwardCheck{v: v, read: read, inline: c.req.Inline},
		calls:        v.calls(),
		from:         v.stretches()[0].record(c.at.Key),
		keepDone:     c.parent.KeepDone,
		dropSignals:  c.parent.DropSignals,
	}
	ways, err := b.waysForward(f)
	if err != nil {
		return err
	}
	return f.refuseForward(v, ErrUnsettled, why, ways)
}

// checkResume refuses to let a run go on after a run above it gave back, or may
// have given back, what it did, or after an undo of it began. It is the one answer to
// whether a run that stopped may go on as it stands: a resume asks it, and so does what
// frees the runs above a changed child (freedBy).
func (st *RunState) checkResume(read ReadRun) error {
	c := forwardCheck{v: st.view(), read: read}
	if err := c.v.checkResumeUndone(read); err != nil {
		return err
	}
	above, err := c.blockersAbove()
	if err != nil || len(above.why) == 0 {
		return err
	}
	f, err := c.v.family(read)
	if err != nil {
		return err
	}
	return f.refuseForward(c.v, ErrMisuse, above.why, []Way{c.newRunAdvice(f)})
}

// OwedCall is a call that an earlier attempt made to undo something, done or
// maybe, which this attempt makes again as it was before it makes another in its
// place.
type OwedCall struct {
	Effect  string // the effect it undoes; "": the whole run undoes one of a run above it
	Key     string // the call
	Request string // its request, "" for one that has none: only a person can settle it
	Attempt int    // the attempt whose history holds it
	Kind    Kind   // which call it is; "" for the body
	Action  string // of a Do: what it calls. The same request sent by another action is another call
	Keyed   bool   // of a Do: it sent its key, so the provider can match one that sends it again
}

// owedCall is call r of an attempt, as one that is owed.
func owedCall(r Record, attempt int) OwedCall {
	o := OwedCall{Key: r.Key, Request: r.Request, Attempt: attempt, Kind: r.Kind}
	if r.Kind == KindDo {
		o.Action, o.Keyed = r.Action, r.Keyed
	}
	return o
}

// owed are the compensations that the history of this generation holds. They are
// read from it when a pass begins, and saved nowhere.
func (st *RunState) owed() []OwedCall {
	all := st.givesBack()
	if !st.hasOlderAttempt() {
		return nil
	}
	v := st.view()
	var out []OwedCall
	for _, u := range v.compensations(func(_ Record, s Stretch) bool { return s.Instance == v.Instance && s.Attempt < v.Attempt }) {
		o := owedCall(u.Record, u.Attempt)
		o.Effect = u.Compensates
		out = append(out, o)
	}
	if !all {
		return out
	}
	add := func(o OwedCall) {
		known := slices.ContainsFunc(out, func(x OwedCall) bool {
			return x.Effect == "" && x.Request == o.Request && x.Action == o.Action && (o.Request != "" || x.Key == o.Key)
		})
		if !known {
			out = append(out, o)
		}
	}
	no := declinedKeys{}
	for _, s := range v.stretches() {
		no.add(s)
		if s.Instance != v.Instance || s.Attempt >= v.Attempt {
			continue
		}
		if no.leavesBody(s) {
			add(OwedCall{Key: FromBody, Request: s.BodyKey, Attempt: s.Attempt})
		}
		for _, r := range s.Records {
			switch {
			case r.hasNoEffect():
			case r.isEffect():
				if r.canHaveHappened(s, no) {
					add(owedCall(r, s.Attempt))
				}
			case r.Kind == KindSpawn:
				for _, l := range s.Children {
					if l.Record == r.Key {
						o := owedCall(r, s.Attempt)
						o.Request = l.Identity
						add(o)
					}
				}
			}
		}
	}
	return out
}

// hasOlderAttempt reports whether the history holds calls or a body of an earlier
// attempt of this generation.
func (st *RunState) hasOlderAttempt() bool {
	return slices.ContainsFunc(st.Past, func(p *PastState) bool { return p.Instance == st.Instance })
}

// mayHaveStoodPruned is Begun.StoodPruned.
func (st *RunState) mayHaveStoodPruned() bool {
	now := Stretch{Instance: st.Instance, Generation: st.Generation, Attempt: st.Attempt}
	return slices.ContainsFunc(st.Past, func(p *PastState) bool {
		return Stretch{Generation: p.Generation, Attempt: p.Attempt, Pruned: p.Pruned}.mayStandPruned(now)
	})
}

// stood is Begun.Stood, read from the history as owed is.
func (st *RunState) stood() []StoodCall {
	if !st.hasOlderAttempt() {
		return nil
	}
	v := st.view()
	var out []StoodCall
	for _, x := range v.notEmptied(v.Stands()) {
		r := x.Record
		if !x.isOf(v.Instance) || x.Attempt == v.Attempt || !r.isEffect() || x.GivenBack {
			continue
		}
		if x.sent != "" && (x.sent != v.SentKey(r) || !x.Done && r.Kind == KindDo && !r.IsKeyOpen()) { // another key now, or it sent nothing under it
			continue
		}
		c := StoodCall{Key: r.Key, Request: r.Request, Done: x.Done, NoKey: x.sent == "", Doubt: x.doubt()}
		if r.Kind == KindDo {
			c.Action = r.Action
		}
		if !slices.Contains(out, c) { // several attempts may have made it
			out = append(out, c)
		}
	}
	return out
}
