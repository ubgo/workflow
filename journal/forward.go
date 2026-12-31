package journal

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// This file is the forward rule (design 4.7, "After a compensation a run only
// goes forward"): a reset never goes back over a compensation that is done, or
// may be. Nothing about it is saved on an effect: the history is the only
// source. The plan of a reset and the write that starts a child ask it here.

// Undone is what is known of a compensation.
type Undone string

const (
	UndoneDone    Undone = "done"    // it undid the effect
	UndoneUnknown Undone = "unknown" // it may or may not have
)

// EffectState is what is known of one effect in the list of a ForwardError.
type EffectState string

const (
	EffectStands         EffectState = "stands"
	EffectMayStand       EffectState = "may stand"
	EffectGivenBack      EffectState = "given back"
	EffectMayBeGivenBack EffectState = "may be given back"
	EffectRuns           EffectState = "still runs"                                 // a run that may still act
	EffectGivesBack      EffectState = "still runs, to give something back"         // a run of a compensation that has not ended
	EffectHalfGivenBack  EffectState = "stopped before it had given something back" // one that stopped as changed: it goes on only on code that fits
	EffectGone           EffectState = "gone"                                       // a run nobody can read any more
)

// Effect is one thing a run, or a run below it, did or may have done, or, with
// EffectRuns, EffectGivesBack, EffectHalfGivenBack and EffectGone, a whole run
// there.
type Effect struct {
	Run  RunID
	Path string // the calls that lead to the run; "" for the run itself
	// Key is the call, with its generation when the run had several; "~body"
	// for the work of a body that saved no call; "" for a whole run.
	Key     string
	Attempt int
	State   EffectState
	By      string // the compensation that gives it its state, "" when none does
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
// compensation. It matches ErrMisuse from a plan or a reset, and ErrUnsettled
// from the write that starts a child, whose run stops as changed.
type ForwardError struct {
	Run RunID     // the run that was asked about
	Why []Blocker // each compensation in the way
	// Top is the run at the top of its family: Run itself, unless a call started
	// it. Only there is it seen what was given back by a run above.
	Top RunID
	// Effects are all that was done, was given back, still stands or still runs,
	// over Top and every run below it.
	Effects []Effect
	Ways    []Way // how to go on

	is error
}

// Unwrap is the sentinel it matches.
func (e *ForwardError) Unwrap() error { return e.is }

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

// compensation is one compensating request, and what is known of it.
type compensation struct {
	Record // the newest record that made it, or the one that is done
	state  Undone
	first  time.Time // when it was first made
	where  int       // the generation it was made in
}

// verb is what it did to its effect, for the list of a refusal.
func (u compensation) verb() string {
	if u.state == UndoneUnknown {
		return "may have given back"
	}
	return "gave back"
}

// requestName names what a compensation asked for: its request, or for a Run,
// which has none, its key in its attempt.
func (r Record) requestName() string {
	if r.Request == "" {
		return fmt.Sprintf("%s~a%d", r.Key, r.Attempt)
	}
	return r.Request
}

// maybe reports whether the call did its work or may have: it is done, or it was
// sent and has no definite answer. One that never got as far as its key sent
// nothing. no holds the keys whose latest answer was a definite no.
func (r Record) maybe(s Stretch, no map[string]bool) bool {
	switch {
	case r.Status == StatusDone:
		return true
	case !r.Unknown() || r.Request == "" && (r.Kind == KindDo || r.Kind == KindCall):
		return false
	}
	return !(r.hasMatchedKey() && no[WithDecline(r.Request, s.Declines[r.Request])])
}

// compensations are the calls that undo an effect and are done, or may be,
// among the records that count holds for, the newest first. A done one is never
// taken back, whatever became of asking again.
func (v View) compensations(count func(Record, Stretch) bool) []compensation {
	var out []compensation
	no := map[string]bool{}
	for _, s := range v.stretches() {
		for _, r := range s.Records {
			if r.hasMatchedKey() && r.Declined() {
				no[WithDecline(r.Request, s.Declines[r.Request])] = true
			}
		}
		for _, r := range s.Records {
			if r.Compensates == "" || r.hasNoEffect() || !count(r, s) || !r.maybe(s, no) {
				continue
			}
			u := compensation{Record: r, state: UndoneUnknown, first: r.Started, where: s.Generation}
			if r.Status == StatusDone {
				u.state = UndoneDone
			}
			i := slices.IndexFunc(out, func(o compensation) bool { return o.Compensates == r.Compensates && o.requestName() == r.requestName() })
			if i < 0 {
				out = append(out, u)
				continue
			}
			if out[i].state == UndoneUnknown && u.state == UndoneDone {
				u.first, out[i] = out[i].first, u
			}
			if !r.Started.IsZero() && r.Started.Before(out[i].first) {
				out[i].first = r.Started
			}
		}
	}
	return out
}

// ofGeneration are the compensations of the generation with this instance.
func (v View) ofGeneration(instance string) []compensation {
	return v.compensations(func(_ Record, s Stretch) bool { return s.Instance == instance })
}

// compensationsOf are the compensations of effect e, a record of stretch s: those
// made from the attempt that made it to the one it ended in.
func (v View) compensationsOf(e Record, s Stretch) []compensation {
	if !e.isEffect() || e.Key == "" {
		return nil
	}
	return v.compensations(func(c Record, x Stretch) bool {
		return c.Compensates == e.Key && x.Instance == s.Instance && e.Attempt <= x.Attempt && x.Attempt <= s.Attempt
	})
}

// isEffect reports whether a call may be compensated.
func (r Record) isEffect() bool { return r.Kind == KindDo || r.Kind == KindRun || r.Kind == KindCall }

// walkFamily calls yield for a run and every run below it, in every attempt and
// generation, detached ones too, until it says stop. One that is gone is not
// yielded; gone tells of it.
func walkFamily(read ReadRun, run RunID, at string, seen map[RunID]bool, yield func(v View, at string) (stop bool), gone func(run RunID, at string) (stop bool)) (bool, error) {
	if seen[run] {
		return false, nil
	}
	seen[run] = true
	v, err := read(run)
	if errors.Is(err, ErrNotFound) {
		return gone(run, at), nil
	}
	if err != nil {
		return false, err
	}
	if yield(v, at) {
		return true, nil
	}
	for _, s := range v.stretches() {
		for _, l := range s.Children {
			if stop, err := walkFamily(read, l.Run, v.pathTo(at, s, l), seen, yield, gone); stop || err != nil {
				return stop, err
			}
		}
	}
	return false, nil
}

// findGivenBack names the first thing that a run, or one below it, gave back or
// may have. Its Text is "" when there is none.
func findGivenBack(read ReadRun, run RunID, at string) (what Blocker, err error) {
	_, err = walkFamily(read, run, at, map[RunID]bool{}, func(v View, at string) bool {
		if all := v.compensations(func(Record, Stretch) bool { return true }); len(all) > 0 {
			u := all[len(all)-1]
			what.Text = fmt.Sprintf("%s/%s (run %s) %s %s", at, callName(v.Generation, u.where, u.Key), v.Run, u.verb(), u.Compensates)
			what.Runs = []RunID{v.Run}
			return true
		}
		for _, s := range v.Past {
			if s.Pruned != nil && s.Pruned.GaveBack {
				what.Text = fmt.Sprintf("generation %d of %s (run %s), which was pruned, gave something back, or may have", s.Generation, at, v.Run)
				what.Runs = []RunID{v.Run}
				return true
			}
		}
		return false
	}, func(RunID, string) bool { return false })
	return what, err
}

// effectBelowWithoutKey says what a run, or one below it, did or may have done
// that cannot be asked for again as the same thing: an effect without a key, or
// one of a run that continued as new, whose keys hold the generation it was
// reached in. "" when there is none.
func effectBelowWithoutKey(read ReadRun, run RunID, at string) (what Blocker, err error) {
	_, err = walkFamily(read, run, at, map[RunID]bool{}, func(v View, at string) bool {
		for _, s := range v.stretches() {
			switch why := v.effectWithoutKey(s); {
			case s.Pruned != nil && s.Pruned.Stood:
				what.Text = fmt.Sprintf("generation %d of %s was pruned", s.Generation, at)
			case why != "":
				what.Text = at + "/" + why
			case s.Instance != v.FirstInstance && (slices.ContainsFunc(s.Records, Record.acted) ||
				slices.ContainsFunc(s.Children, func(l ChildLink) bool {
					return !slices.ContainsFunc(s.Records, func(r Record) bool { return r.Key == l.Record })
				})):
				what.Text = at + " continued as new after it did something, and may ask for that in another generation, under another key"
			default:
				continue
			}
			return true
		}
		return false
	}, func(run RunID, at string) bool {
		what = Blocker{Text: fmt.Sprintf("%s (run %s) is gone", at, run), Runs: []RunID{run}}
		return true
	})
	return what, err
}

// acted reports whether the call has an effect that is done or may be.
func (r Record) acted() bool {
	return (r.isEffect() || r.Kind == KindSpawn) && !r.hasNoEffect() && (r.Status == StatusDone || r.Unknown())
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

// blockers names every compensation that a reset of v at seq would go back over,
// and then those of the runs above it. x is the call at the reset point, the zero
// Record for the start.
func (p *ResetPlan) blockers(v View, calls []Record, seq int64, x Record, next map[string]bool, read ReadRun) ([]Blocker, error) {
	b := goingBack{v: v, calls: calls, seq: seq, read: read}
	own, err := b.ownBlockers(x)
	if err != nil {
		return nil, err
	}
	below, err := b.childBlockers(next, p.req.KeepDone)
	if err != nil {
		return nil, err
	}
	above, err := p.blockersAbove(v, read)
	if err != nil {
		return nil, err
	}
	why := append(own, below...)
	if v.Parent != nil && v.Parent.Undoing { // it undoes an effect above, and is not to do that twice
		bare, err := b.couldUndoTwice()
		if err != nil {
			return nil, err
		}
		if bare.Text != "" {
			bare.Text = "this run is part of giving something back, and this reset could do it twice: " + bare.Text + ". Check the provider"
			why = append(why, bare)
		}
	}
	slices.Reverse(why)
	return uniqueTexts(append(why, above...)), nil
}

// goingBack is one reset of a run as the forward rule looks at it: the calls
// before seq stay, the others are made again.
type goingBack struct {
	v     View
	calls []Record
	seq   int64
	read  ReadRun
}

// hasKept reports whether a call that stays is one that is holds for.
func (b goingBack) hasKept(is func(Record) bool) bool {
	return slices.ContainsFunc(b.calls, func(r Record) bool { return r.Seq < b.seq && is(r) })
}

// isKept reports whether the call with this key stays.
func (b goingBack) isKept(key string) bool {
	return b.hasKept(func(r Record) bool { return r.Key == key })
}

// ownBlockers names the compensations of the run's own generation in the way. x
// is the call at the reset point.
func (b goingBack) ownBlockers(x Record) (why []Blocker, err error) {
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
		case x.Compensates == "" || x.hasNoEffect():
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

// childBlockers names what the runs below gave back whose call is made again:
// those of every attempt of the generation, but for a child that ended done and
// is kept so. next are the identities that get a new child.
func (b goingBack) childBlockers(next map[string]bool, keepDone bool) (why []Blocker, err error) {
	for _, s := range b.v.stretches() {
		for _, l := range s.Children {
			if s.Instance != b.v.Instance || b.isKept(l.Record) {
				continue
			}
			if b.read == nil {
				return nil, fmt.Errorf("%w: a plan of a run with children needs a way to read them", ErrMisuse)
			}
			if keepDone && !next[l.Identity] {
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
				why = append(why, what.with(", and this reset would make "+l.Record+" again"))
			}
		}
	}
	return why, nil
}

// couldUndoTwice says what a run that is part of a compensation would do a
// second time with nothing to match it by. Its Text is "" when there is
// nothing: of its own work first, then of the runs below it.
func (b goingBack) couldUndoTwice() (bare Blocker, err error) {
	if again := slices.DeleteFunc(slices.Clone(b.calls), func(r Record) bool { return r.Seq < b.seq }); len(again) > 0 || len(b.calls) == 0 {
		now := b.v.stretches()[0]
		if now.Records = again; len(b.calls) > 0 {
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

// blockersAbove names what a run above v gave back, or may have, since it made
// the call that leads to v: a child started again alone would act for an order
// that no longer counts, a parcel sent after the card was refunded. What was
// given back before that call its run knew of. A run that is itself part of a
// compensation is held to its own call alone: other things given back beside it
// are no reason to leave it half done. It refuses a run let go by a pruned
// generation, and one below it: the line above says what they came to, and that
// must stay so.
func (p *ResetPlan) blockersAbove(v View, read ReadRun) (why []Blocker, err error) {
	part, below := v.Parent != nil && v.Parent.Undoing, v.Run
	for v.Parent != nil {
		if v.LetGo { // what came of it is one line above, which nothing below may change any more
			return nil, fmt.Errorf("%w: run %s is part of a generation of run %s that was pruned, and no longer starts again on its own: start a new run", ErrMisuse, below, v.Parent.Run)
		}
		at, named := ParseAddress(v.Parent.Address)
		if read == nil {
			return nil, fmt.Errorf("%w: a plan of a child needs a way to read the run above it", ErrMisuse)
		}
		up, err := read(v.Parent.Run)
		if errors.Is(err, ErrNotFound) {
			p.Notes = append(p.Notes, fmt.Sprintf("run %s, which called %s, is gone: nobody can say whether it gave back what this run did", v.Parent.Run, v.Run))
			return why, nil
		}
		if err != nil {
			return nil, err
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
					why = append(why, Blocker{Text: text, Runs: []RunID{up.Run}})
				}
				if part || call.Compensates != "" || named && (at.Key != call.Key || at.Attempt != call.Attempt) {
					continue
				}
				for _, u := range up.ofGeneration(s.Instance) {
					before := u.first.Before(call.Started) && !u.first.IsZero() || u.Seq != 0 && u.Seq < call.Seq
					if !before && !slices.ContainsFunc(own, func(o compensation) bool { return o.Key == u.Key && o.requestName() == u.requestName() }) {
						text := fmt.Sprintf("%s of run %s, above this one, %s %s after it made %s, which leads here", u.Key, up.Run, u.verb(), u.Compensates, l.Record)
						why = append(why, Blocker{Text: text, Runs: []RunID{up.Run}})
					}
				}
			}
		}
		v = up
	}
	return why, nil
}

// checkForwardOnly refuses the reset when a compensation is in its way.
func (p *ResetPlan) checkForwardOnly(v View, calls []Record, x Record, next map[string]bool, read ReadRun) error {
	why, err := p.blockers(v, calls, p.fromSeq, x, next, read)
	if err != nil {
		return err
	}
	if len(why) == 0 && len(v.ofGeneration(v.Instance)) == 0 {
		return nil
	}
	top, err := v.top(read)
	if err != nil {
		return err
	}
	if p.Effects, err = v.effects(top.Run, read); err != nil || len(why) == 0 {
		return err
	}
	e := &ForwardError{Run: v.Run, Why: why, Top: top.Run, Effects: p.Effects, is: ErrMisuse}
	e.Ways, err = p.waysForward(v, top, calls, x, e.Effects, read)
	return cmp.Or(err, error(e))
}

// waysForward are the ways on from a refusal, each only where it is true.
func (p *ResetPlan) waysForward(v, top View, calls []Record, x Record, effects []Effect, read ReadRun) ([]Way, error) {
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
	return append(uniqueTexts(out), p.newRunAdvice(v, top, effects)), nil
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
func (p *ResetPlan) newRunAdvice(v, top View, effects []Effect) Way {
	w := Way{NewRun: true}
	var stands, runs, gives, half, unsure []effectName
	names := effectNames(effects)
	for i, e := range effects {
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
	_, err = walkFamily(root, top, "", map[RunID]bool{}, func(x View, at string) bool {
		if x.Status.isLive() && x.Parent != nil && x.Parent.Undoing && x.Run != top {
			state := EffectGivesBack
			if x.Status == RunChanged {
				state = EffectHalfGivenBack
			}
			out = append(out, Effect{Run: x.Run, Path: at, Attempt: x.Attempt, State: state})
		}
		return false
	}, func(RunID, string) bool { return false })
	return out, err
}

// checkForwardOnly stops the start of a child that would go back over a
// compensation: of the child itself, or of one that this call had under the same
// identity. The plan asked the same; since then the child may have given
// something back.
func (c *childStart) checkForwardOnly() error {
	read := readerOf(c.tx)
	a, _ := ParseAddress(c.req.Parent.Address)
	v := c.parent.view()
	runs := v.runsFor(c.req.Parent.Identity)
	if c.st != nil && !slices.ContainsFunc(runs, func(m childRun) bool { return m.run == c.st.Run }) {
		runs = append(runs, childRun{run: c.st.Run})
	}
	var why []Blocker
	for _, m := range runs {
		what, err := findGivenBack(read, m.run, a.Key)
		if err != nil {
			return err
		}
		if what.Text != "" {
			why = append(why, what.with(", and "+a.Key+" is about to be made again"))
		}
		if !c.req.Parent.Undoing {
			continue
		}
		if what, err = effectBelowWithoutKey(read, m.run, a.Key); err != nil {
			return err
		}
		if what.Text != "" {
			what.Text = a.Key + " is part of giving something back, and made again it could do it twice: " + what.Text + ". Check the provider"
			why = append(why, what)
		}
	}
	if len(why) == 0 {
		return nil
	}
	top, err := v.top(read)
	if err != nil {
		return err
	}
	e := &ForwardError{Run: v.Run, Why: why, Top: top.Run, is: ErrUnsettled}
	if e.Effects, err = v.effects(top.Run, read); err != nil {
		return err
	}
	p := &ResetPlan{req: ResetRequest{From: a.Key, KeepDone: c.parent.KeepDone, Inline: c.req.Inline}}
	var calls []Record
	for _, r := range v.Records {
		if r.Kind != KindSignal {
			calls = append(calls, r)
		}
	}
	x := v.stretches()[0].record(a.Key)
	p.fromSeq = x.Seq
	e.Ways, err = p.waysForward(v, top, calls, x, e.Effects, read)
	return cmp.Or(err, error(e))
}

// checkResume refuses to let a run go on after a run above it gave back, or may
// have given back, what it did.
func (st *RunState) checkResume(read ReadRun) error {
	v, p := st.view(), &ResetPlan{}
	why, err := p.blockersAbove(v, read)
	if err != nil || len(why) == 0 {
		return err
	}
	top, err := v.top(read)
	if err != nil {
		return err
	}
	e := &ForwardError{Run: v.Run, Why: why, Top: top.Run, is: ErrMisuse}
	if e.Effects, err = v.effects(top.Run, read); err != nil {
		return err
	}
	e.Ways = []Way{p.newRunAdvice(v, top, e.Effects)}
	return e
}

// OwedCall is a call that an earlier attempt made to undo something, done or
// maybe, which this attempt makes again as it was before it makes another in its
// place.
type OwedCall struct {
	Effect  string // the effect it undoes; "": the whole run undoes one of a run above it
	Key     string // the call
	Request string // its request, "" for one that has none: only a person can settle it
	Attempt int    // the attempt whose history holds it
}

// owed are the compensations that the history of this generation holds. They are
// read from it when a pass begins, and saved nowhere.
func (st *RunState) owed() []OwedCall {
	all := st.Parent != nil && st.Parent.Undoing
	if !slices.ContainsFunc(st.Past, func(p *PastState) bool { return p.Instance == st.Instance }) {
		return nil
	}
	v := st.view()
	var out []OwedCall
	for _, u := range v.compensations(func(_ Record, s Stretch) bool { return s.Instance == v.Instance && s.Attempt < v.Attempt }) {
		out = append(out, OwedCall{Effect: u.Compensates, Key: u.Key, Request: u.Request, Attempt: u.Attempt})
	}
	if !all {
		return out
	}
	add := func(o OwedCall) {
		if !slices.ContainsFunc(out, func(x OwedCall) bool {
			return x.Effect == "" && x.Request == o.Request && (o.Request != "" || x.Key == o.Key)
		}) {
			out = append(out, o)
		}
	}
	no := map[string]bool{}
	for _, s := range v.stretches() {
		for _, r := range s.Records {
			if r.hasMatchedKey() && r.Declined() {
				no[WithDecline(r.Request, s.Declines[r.Request])] = true
			}
		}
		if s.Trace() == BodyNo && s.BodyKeyed {
			no[s.BodyKey] = true
		}
		if s.Instance != v.Instance || s.Attempt >= v.Attempt {
			continue
		}
		if end := s.Trace(); (end == BodyDone || end == BodyUnknown) && !no[s.BodyKey] {
			add(OwedCall{Key: FromBody, Request: s.BodyKey, Attempt: s.Attempt})
		}
		for _, r := range s.Records {
			switch {
			case r.hasNoEffect() || r.Kind != KindSpawn && !(r.isEffect() && r.maybe(s, no)):
			case r.Kind != KindSpawn:
				add(OwedCall{Key: r.Key, Request: r.Request, Attempt: s.Attempt})
			default:
				for _, l := range s.Children {
					if l.Record == r.Key {
						add(OwedCall{Key: r.Key, Request: l.Identity, Attempt: s.Attempt})
					}
				}
			}
		}
	}
	return out
}
