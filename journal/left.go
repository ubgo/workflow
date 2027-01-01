package journal

import (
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
	claimOn := func(s Stand) compensationClaim { return v.claimUnder(s, above) }
	for _, s := range v.notEmptied(withWords(stands, claimOn)) {
		isSpoken := s.Body() || s.Record.Kind == KindSpawn || named[s.effect] || s.word.state == ""
		if compensating[s.place(v.Run)] || s.Reached && isSpoken { // Reached: the attempt that did it again speaks for it
			continue
		}
		told := v.toldBelow(s.Record, *s.in)
		x := remains{Stand: s}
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
	all     bool     // each of them told
	nothing bool     // nothing is left in any
	but     []string // what a compensation of the call does not speak for, a few by name
	more    int      // how many more of these there are
}

// toldBelow reads what the children of call r, a record of stretch s, told. Any other
// call or a body has none below it.
func (v View) toldBelow(r Record, s Stretch) toldBelow {
	switch {
	case r.wentOn:
		return toldBelow{}
	case r.Kind == KindCall:
		return toldBelow{all: r.heardEnd(), nothing: r.NothingLeft, but: r.Untold, more: r.UntoldMore}
	case r.Kind == KindSpawn:
		g, ok := v.leftByGroup(Address{Instance: s.Instance, Attempt: r.Attempt, Key: r.Key})
		return toldBelow{all: ok, nothing: g.NothingLeft, but: g.Untold, more: g.UntoldMore}
	}
	return toldBelow{all: true}
}

// leftBelow is what a GroupEnd tells of what the children left, without the children:
// there may be very many.
type leftBelow struct {
	NothingLeft                  bool
	Untold                       []string
	UntoldMore                   int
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

// What the error of a run says of what it left: mayStand begins the list, and whatHolds stands
// behind it. The word is a careful one, since the run asks no other run: so it stays true of a
// quoted list too, whatever became of the things since.
const (
	mayStand    = "may still stand: "
	whatHolds   = " (undo.Plan says what does)"
	nothingLeft = "; nothing of that is left"
)

// ListsWhatIsLeft reports whether the text names things that may still stand. It is as old as the
// end of the run that wrote it: a run above it, or an undo, may have given some of them back since.
// The last word counts: a run that quotes such a list and says that nothing of it is left names nothing.
func (e *SavedError) ListsWhatIsLeft() bool {
	return e != nil && strings.LastIndex(e.Msg, mayStand) > strings.LastIndex(e.Msg, nothingLeft)
}

// sayWhatIsLeft takes the mark "permanent" from the error of a failed run that left
// something: who reads it would take the whole run for refused, and pay another way
// for what was paid. Its text names a few of the things that are left. The last word about
// that is the run's own: where the error quotes the list of a run below, the run says its own
// behind it, also when that is empty.
func (st *RunState) sayWhatIsLeft() {
	if st.Err == nil {
		return
	}
	if msg := st.Err.Msg; !hasCode(st.Err.Code, codePermanent) && !strings.Contains(msg, mayStand) {
		return
	}
	v := st.view()
	said, left := nothingLeft, v.left(v.Stands())
	switch {
	case len(left) > 0:
		names, more := v.namesOf(left)
		said = "; " + mayStand + someOf(names, more) + whatHolds
	case strings.LastIndex(st.Err.Msg, mayStand) <= strings.LastIndex(st.Err.Msg, nothingLeft): // it quotes none, or a run below said so
		return
	}
	err := *st.Err // another reader may hold the old one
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

// leftName is the name of something that is left.
type leftName struct {
	text string // as a person reads it
	same string // what makes it one with another: calls of a child have one name in each attempt
}

// namesIn are the names of what x left: its own, or those that its child told of.
func (v View) namesIn(x remains) (out []leftName) {
	generations, older := v.highestGeneration(), v.attemptBefore(x.Stand)
	add := func(name func(older int) string) {
		n := leftName{text: name(older), same: name(older)}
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
		add(func(older int) string { return x.name(generations, older) })
	}
	for _, told := range x.below {
		add(func(older int) string {
			return ofAttempt(CallName(generations, x.Generation, x.Record.Key), older) + "/" + told
		})
	}
	return out
}

// namesOf name the first few things, and count the others, those too that a child left and
// did not name. Two attempts may have left the same runs under one name, as a Spawn that was
// made again does: that is said once, and what the second one did
// not name is not counted. So there are at least so many more. Two calls with an effect of
// their own are two things.
func (v View) namesOf(left []remains) (names []string, more int) {
	said, things := map[string]bool{}, 0
	for _, x := range left {
		var of []string
		for _, n := range v.namesIn(x) {
			if !said[n.same] {
				said[n.same] = true
				of = append(of, n.text)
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

// name is the thing for a person who reads that it may still stand. An older attempt, 0 for
// none, is named: the call of that name in the newest one is another.
func (s Stand) name(generations, older int) string {
	what := CallName(generations, s.Generation, s.Record.Key)
	switch {
	case s.Pruned:
		return fmt.Sprintf("what generation %d did, whose history was deleted", s.Generation)
	case s.Body():
		what = CallName(generations, s.Generation, "the work of the body")
	}
	return ofAttempt(what, older)
}
