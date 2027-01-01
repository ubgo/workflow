package journal

import (
	"cmp"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
)

// mostLeft is how many things the error of a run names.
const mostLeft = 3

// remains is one thing that a run left: it stands, or may, and was not given back.
type remains struct {
	Stand
	// below names what is left, when the thing is a call that was given back and its
	// child had not told of all that it left, and more is how many it does not name.
	below []string
	more  int
	// told is all that the runs below it told, and rest the doubt about what its refund does
	// not speak for (restDoubt): each of below has it, beside what it says of itself.
	told toldBelow
	rest Doubt
}

// left is what of the run and of the runs below it stands or may and was not given
// back. A compensation is none of it, nor is a call whose child left nothing. It is what
// Standings yields without the word UndoneDone and without what a later attempt speaks for
// (Stand.Reached). It is read from the run alone: each child told
// at its end what Standings would find in it. What nobody told of counts as left.
func (v View) left(stands []Stand) []remains { return v.leftUnder(stands, compensationClaim{}) }

// untold is what of it would still be left after the caller gave back, for sure, the call
// that started the run: what the caller is not told of, or may not take for given back.
func (v View) untold(stands []Stand) []remains {
	return v.leftUnder(stands, compensationClaim{made: true, firstMade: v.LastPass, lastMade: v.LastPass, over: v.LastPass})
}

// leftUnder is what is left under the claim of a call above (claimBelow).
func (v View) leftUnder(stands []Stand, above compensationClaim) []remains {
	v = v.withUndone()
	named := map[string]bool{} // the effects (Stand.effect) that are in out
	compensating := v.CompensatingCalls()
	var out []remains
	claimOn := func(s Stand) compensationClaim {
		claim, _ := v.claimUnder(s, above)
		return claim
	}
	for _, s := range v.notEmptied(withWords(stands, claimOn)) {
		isSpoken := s.Body() || s.Record.Kind == KindSpawn || named[s.effect] || s.word.state == ""
		if compensating[s.place(v.Run)] || s.Reached && isSpoken { // Reached: the attempt that did it again speaks for it
			continue
		}
		told := v.toldBelow(s.Record, *s.in)
		x := remains{Stand: s, told: told, rest: v.restDoubt(s, above)}
		switch {
		case s.word.state != UndoneDone:
			out = append(out, x)
			named[s.effect] = true
		case s.Reached: // the later call of the same child is in the list, or its child told that nothing is left: each end tells of every attempt
		case !told.all || len(told.but) > 0 || s.Pruned && !s.GivenBack && s.in.Pruned.Children > 0: // a line does not say what the children told
			x.below, x.more = told.but, told.more
			out = append(out, x)
		}
	}
	return out
}

// restDoubt is the doubt about what the runs below call s left and its refund does not speak
// for. What a child told here is old when a later call asked it again.
func (v View) restDoubt(s Stand, above compensationClaim) Doubt {
	claim, isPartly := v.claimUnder(s, above)
	rest := Stand{word: claim.wordOfRest()}
	if isPartly {
		rest.word = word{UndoneUnknown, claim.by}
	}
	return rest.doubt()
}

// notEmptied are those of the stands of which something is left, or may be: not a call
// whose child told that nothing is, in its end there or in a later one, and not the line of
// an attempt of which nothing was left when it was pruned. Whoever says of a call that its
// work stands, or may, asks this or looks into the child.
func (v View) notEmptied(stands []Stand) []Stand {
	emptied := v.emptiedCalls()
	return slices.DeleteFunc(slices.Clone(stands), func(s Stand) bool {
		if s.Pruned {
			return !s.in.Pruned.mayStand()
		}
		return v.toldBelow(s.Record, *s.in).nothing || emptied[s.at()]
	})
}

// callAt is the place of a call in the history of a run.
type callAt struct {
	generation, attempt int
	key                 string
}

func (s Stand) at() callAt { return callAt{s.Generation, s.Attempt, s.Record.Key} }

// emptiedCalls are the calls of which nothing is left, by what later calls of the same
// children told: a child tells at each end of all its attempts, so its last word stands.
func (v View) emptiedCalls() map[callAt]bool {
	if len(v.Past) == 0 {
		return nil
	}
	last := map[RunID]bool{} // whether the newest call of the run heard that nothing is left
	out := map[callAt]bool{}
	for _, s := range v.stretches() {
		nothing := map[string]bool{}
		for _, r := range s.Records {
			if r.Kind == KindCall || r.Kind == KindSpawn {
				nothing[r.Key] = v.toldBelow(r, s).nothing
			}
		}
		for _, l := range s.Children {
			if _, newer := last[l.Run]; !newer {
				last[l.Run] = nothing[l.Record]
			}
			at := callAt{s.Generation, s.Attempt, l.Record}
			empty, more := out[at]
			out[at] = last[l.Run] && (empty || !more)
		}
	}
	return out
}

// toldBelow is what the runs that a call started told of what they left.
type toldBelow struct {
	all     bool      // each of them told
	nothing bool      // nothing is left in any
	but     []string  // what a compensation of the call does not speak for, a few by name
	more    int       // how many more of these there are
	left    LeftState // of what is left, "" when nobody told
}

// toldBelow reads what the children of call r, a record of stretch s, told. Any other
// call or a body has none below it.
func (v View) toldBelow(r Record, s Stretch) toldBelow {
	switch {
	case r.wentOn:
		return toldBelow{}
	case r.Kind == KindCall:
		return toldBelow{all: r.heardEnd(), nothing: r.NothingLeft, but: r.Untold, more: r.UntoldMore, left: r.Left}
	case r.Kind == KindSpawn:
		g, ok := v.leftByGroup(Address{Instance: s.Instance, Attempt: r.Attempt, Key: r.Key})
		return toldBelow{all: ok, nothing: g.NothingLeft, but: g.Untold, more: g.UntoldMore, left: g.Left}
	}
	return toldBelow{all: true}
}

// leftBelow is what a GroupEnd tells of what the children left, without the children:
// there may be very many.
type leftBelow struct {
	NothingLeft                  bool
	Untold                       []string
	UntoldMore                   int
	Left                         LeftState
	Succeeded, Failed, Cancelled int
}

// startedNone reports whether r, a call of stretch s, is a Spawn of an empty list: it
// started no run, so it did nothing. The counts of its group tell.
func (v View) startedNone(r Record, s Stretch) bool {
	if r.Kind != KindSpawn {
		return false
	}
	g, ok := v.leftByGroup(Address{Instance: s.Instance, Attempt: r.Attempt, Key: r.Key})
	return ok && g.Succeeded+g.Failed+g.Cancelled == 0
}

// leftByGroup is what the children of the Spawn at that address left, once all ended.
func (v View) leftByGroup(at Address) (left leftBelow, ok bool) {
	name := at.GroupSignal()
	for _, s := range v.stretches() {
		for _, r := range s.Records {
			if r.Kind == KindSignal && r.ID == name {
				err := json.Unmarshal(r.Output, &left)
				return left, err == nil
			}
		}
	}
	return left, false
}

// notGivenBack begins the list of what a run left, in its error. An error that has it may quote
// the list of a run below.
const notGivenBack = "not given back: "

// notAllOfIt stands behind the name of a call that was given back but for a part: the list of what
// is left names that, or counts it.
const notAllOfIt = " (but not all of it)"

// ListsWhatIsLeft reports whether the text names things that were not given back. That was so when
// the run ended which wrote it: a run above it, or an undo, may have given some of them back since.
func (e *SavedError) ListsWhatIsLeft() bool {
	return e != nil && strings.Contains(e.Msg, notGivenBack)
}

// sayWhatIsLeft takes the mark "permanent" from the error of a failed run that left
// something: who reads it would take the whole run for refused, and pay another way
// for what was paid. Its text names a few of the things that are left. The last word about
// that is the run's own: where the error quotes what a run below left, and something spoke of
// that since, the run says so behind it, whatever the code.
func (st *RunState) sayWhatIsLeft() {
	if st.Err == nil {
		return
	}
	permanent, quotes := hasCode(st.Err.Code, codePermanent), strings.Contains(st.Err.Msg, notGivenBack)
	if !permanent && !quotes {
		return
	}
	v := st.view()
	stands := v.Stands()
	left := v.left(stands)
	said, outdated := "", false
	if quotes {
		said, outdated = v.givenBackSince(stands, left)
	}
	if len(left) > 0 && (permanent || outdated) {
		names, more := v.namesOf(left)
		said += "; " + notGivenBack + someOf(names, more)
	}
	if said == "" {
		return
	}
	err := *st.Err // the caller's own stays as it is
	if len(left) > 0 {
		err.Code = AsPartial(err.Code)
	}
	err.Msg += said
	st.Err = &err
}

// someOf are the names, and how many more there are.
func someOf(names []string, more int) string {
	said := strings.Join(names, ", ")
	if more > 0 {
		said += fmt.Sprintf(" and %d more", more)
	}
	return said
}

// givenBackSince names the calls that are given back, of those whose own error told what they
// left: an error of the run that quotes one of these would send a person to give it back once
// more. One whose child told of things that the refund does not speak for is named too, with
// notAllOfIt: the rest is back. outdated reports whether anything spoke of one since, also when
// nobody knows whether it is back. Which one is quoted it does not ask, since the flow may have
// written the text anew.
func (v View) givenBackSince(stands []Stand, left []remains) (said string, outdated bool) {
	isLeft, isPartly := map[callAt]bool{}, map[callAt]bool{}
	for _, x := range left {
		isLeft[x.at()], isPartly[x.at()] = true, len(x.below) > 0
	}
	var names []string
	for _, s := range stands {
		r := s.Record
		if r.Err == nil || !strings.Contains(r.Err.Msg, notGivenBack) || s.Reached || s.doubt() == NoDoubt {
			continue
		}
		outdated = true
		name := ofAttempt(CallName(v.highestGeneration(), s.Generation, r.Key), v.attemptBefore(s))
		if isPartly[s.at()] {
			name += notAllOfIt
		}
		if (!isLeft[s.at()] || isPartly[s.at()]) && !slices.Contains(names, name) {
			names = append(names, name)
		}
	}
	if len(names) == 0 {
		return "", outdated
	}
	some := min(len(names), mostLeft)
	return "; given back since: " + someOf(names[:some], len(names)-some), true
}

// leftName is the name of something that is left.
type leftName struct {
	text  string // as a person reads it, without the doubt
	same  string // what makes it one with another: calls of a child have one name in each attempt
	aside string // what is not known of it: unknownBelow, and the words of its doubt (Doubt.aside)
}

// namesIn are the names of what x left: its own, or those that its child told of.
func (v View) namesIn(x remains) (out []leftName) {
	generations, older := v.highestGeneration(), v.attemptBefore(x.Stand)
	add := func(name func(older int) string, aside string) {
		n := leftName{text: name(older), same: name(older), aside: aside}
		switch { // the tries of one effect are one thing, and two runs under one name are two
		case x.Record.Kind == KindCall && x.effect != "":
			n.same = x.effect + "/" + name(0)
		case x.Record.Kind == KindSpawn && len(x.in.Children) > 0:
		case x.Record.Kind == KindCall, x.Record.Kind == KindSpawn:
			n.same = name(0)
		}
		out = append(out, n)
	}
	if len(x.below) == 0 {
		add(func(older int) string { return x.name(generations, older) }, x.unknownBelow()+x.whole().aside())
	}
	for _, told := range x.below {
		name, aside := cutAside(told)
		aside = cmp.Or(aside, x.rest.aside())
		add(func(older int) string {
			return ofAttempt(CallName(generations, x.Generation, x.Record.Key), older) + "/" + name
		}, aside)
	}
	return out
}

// namesOf name the first few things, and count the others, those too that a child left and
// did not name. Two attempts may have left the same runs under one name, as a Spawn that was
// made again does: that is said once, with the doubt about either, and what the second one did
// not name is not counted. So there are at least so many more. Two calls with an effect of
// their own are two things.
func (v View) namesOf(left []remains) (names []string, more int) {
	said, things, asides := map[string]bool{}, 0, map[string]string{}
	all := make([][]leftName, len(left))
	for i, x := range left {
		all[i] = v.namesIn(x)
		for _, n := range all[i] {
			asides[n.same] = cmp.Or(asides[n.same], n.aside)
		}
	}
	for i, x := range left {
		var of []string
		for _, n := range all[i] {
			if !said[n.same] {
				said[n.same] = true
				of = append(of, n.text+asides[n.same])
			}
		}
		switch {
		case len(of) == 0:
		case things == mostLeft:
			more += len(of) + x.more
		default:
			things++
			names = append(names, of...)
			more += x.more
		}
	}
	return names, more
}

// attemptBefore is the attempt that made s, when the run started again since in the same
// generation, else 0. That may be a generation that has ended: undo names its calls the same way.
func (v View) attemptBefore(s Stand) int {
	newest := 0
	if s.Generation == v.Generation {
		newest = v.Attempt
	}
	for _, p := range v.Past {
		if p.Generation == s.Generation {
			newest = max(newest, p.Attempt)
		}
	}
	if s.Attempt >= newest {
		return 0
	}
	return s.Attempt
}

// ofAttempt adds the attempt to the name of a call, when it is an older one and not 0.
func ofAttempt(name string, older int) string {
	if older == 0 {
		return name
	}
	return fmt.Sprintf("%s of attempt %d", name, older)
}

// What stands behind the name of a thing of which nobody knows whether it was done, or of a call
// when that is so of something below it.
const (
	nobodyKnows = " (nobody knows whether it was done)"
	notAllKnown = " (nobody knows whether all of it was done)"
)

// unknownBelow is what stands behind the name of a call when its children told of something of
// which nobody knows whether it was done: a person who gives all of it back may give back what
// was never taken.
func (x remains) unknownBelow() string {
	if x.isParent() && !x.Record.wentOn && x.happened() && (x.told.left == LeftSome || x.told.left == LeftUnknown) {
		return notAllKnown
	}
	return ""
}

// name is the thing for a person who reads that it was not given back, without its doubt. An
// older attempt, 0 for none, is named: the call of that name in the newest one may have been
// given back.
func (s Stand) name(generations, older int) string {
	what := CallName(generations, s.Generation, s.Record.Key)
	switch {
	case s.Pruned:
		return fmt.Sprintf("what generation %d did, whose history was deleted", s.Generation)
	case s.Body():
		what = CallName(generations, s.Generation, "the work of the body")
	}
	what = ofAttempt(what, older)
	switch {
	case s.Record.wentOn:
		what += " (a run below it was started again alone since: undo.Plan says what stands)"
	case !s.happened():
		what += nobodyKnows
	}
	return what
}
