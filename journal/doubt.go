package journal

import "slices"

// Doubt is why something that stands, or may, is perhaps given back already. Who shows such a
// thing to a person says it too, or that person gives it back once more by hand.
type Doubt string

const (
	NoDoubt     Doubt = ""       // nothing was made to give it back, or that was refused
	DoubtRefund Doubt = "refund" // a compensation speaks of it, and nobody knows whether it gave it back
	DoubtUndo   Doubt = "undo"   // an undo that was to give it back began: undo.Plan says what came of it
)

// doubtPart: something of it stands, and another part was given back, or may have been. It is
// about a call whose child told of both (ChildEnd.Left), and no word for one thing.
const doubtPart Doubt = "part"

// whole is the doubt about a thing that is left, with all that the runs below it told. The name
// of the thing has its words, and what the run tells at its end is made of it (stateOf), so the
// two cannot differ. What nobody told is a doubt too: a child whose end was not heard, or that
// went on since, may have given something back itself, and a person who gives back for a flat
// word pays twice. The refund of a thing, when one is in doubt, may not speak for all of it: the
// rest then stands.
func (x remains) whole() Doubt {
	isParent := x.Record.Kind == KindCall || x.Record.Kind == KindSpawn
	switch d := x.doubt(); {
	case d == DoubtRefund && x.word.state == UndoneUnknown && x.rest == NoDoubt && x.told.restStands():
		return doubtPart
	case d != NoDoubt:
		return d
	case x.Pruned && (x.in.Pruned.GaveBack || x.in.Pruned.WentOn):
		return DoubtRefund
	case !isParent, x.told.left == LeftStands:
		return NoDoubt
	case x.told.left == LeftPart:
		return doubtPart
	}
	return DoubtRefund
}

// restStands reports whether something stands of what a refund of the call does not speak for,
// as far as the children told: a thing that is named without a doubt. When each name has one and
// there are more things than names, it may be one of those, if anything stands at all.
func (t toldBelow) restStands() bool {
	return slices.ContainsFunc(t.but, isFlat) || t.more > 0 && (t.left == LeftStands || t.left == LeftPart)
}

// isFlat reports whether a name has no aside: the thing stands, as far as anybody knows.
func isFlat(name string) bool {
	_, aside := cutAside(name)
	return aside == ""
}

// leftState is the doubt as a run tells it at its end.
func (d Doubt) leftState() LeftState {
	switch d {
	case NoDoubt:
		return LeftStands
	case doubtPart:
		return LeftPart
	}
	return LeftDoubt
}

// stateOf is what the run tells of left, those of its stands that are left.
func (v View) stateOf(stands []Stand, left []remains) LeftState {
	var fold leftFold
	isLeft, givesBack := map[callAt]bool{}, v.CompensatingCalls()
	for _, x := range left {
		isLeft[x.at()] = true
		if len(x.below) == 0 {
			fold.add(x.whole().leftState())
			continue
		}
		fold.back = true // but for the rest
		if x.told.restStands() {
			fold.add(x.rest.leftState())
			continue
		}
		fold.add(LeftDoubt)
	}
	for _, s := range stands {
		fold.back = fold.back || !isLeft[s.at()] && !s.Reached && !givesBack[s.place(v.Run)]
	}
	return fold.state()
}

// doubt is the one answer for every text that names something that stands. It takes all that is
// known of the thing, so no caller can leave a part of it out. An undo goes first: undo.Plan
// tells of a refund too. A refund that is done is a doubt as well when the thing is named all the
// same, as a call is whose child did not tell what it left.
func (s Stand) doubt() Doubt {
	switch {
	case s.UndoBegan:
		return DoubtUndo
	case s.word.state != "":
		return DoubtRefund
	}
	return NoDoubt
}

// state is what is known of it in one word, for the list of a refused reset and the line on a
// child left behind. A refund in doubt goes first here, since the list names that call.
func (s Stand) state() EffectState {
	switch {
	case s.word.state == UndoneDone:
		return EffectGivenBack
	case s.word.state == UndoneUnknown:
		return EffectMayBeGivenBack
	case s.UndoBegan:
		return EffectUndoBegan
	case s.happened():
		return EffectStands
	}
	return EffectMayStand
}

// asides are what stands behind the name of a thing in a list, by its doubt.
var asides = map[Doubt]string{
	DoubtUndo:   " (an undo of that began: undo.Plan says what came of it)",
	DoubtRefund: " (it may have been given back)",
	doubtPart:   " (a part of it may have been given back)",
}

// aside is what stands behind the name of a thing in a list, "" without a doubt.
func (d Doubt) aside() string { return asides[d] }

// workOfGone names what a run did that nobody can read any more, for the end that its parent
// hears. The parent names it only once it gave the call back: that may have covered it.
func workOfGone(run RunID) string { return "the work of run " + string(run) + DoubtRefund.aside() }

// cutAside takes the aside from the end of a name.
func cutAside(name string) (bare, aside string) {
	for _, a := range asides {
		if n := len(name) - len(a); n >= 0 && name[n:] == a {
			return name[:n], a
		}
	}
	return name, ""
}

// known says in words how much is known of it, when it is not known to be given back.
func (s Stand) known() string {
	switch d := s.doubt(); {
	case d == DoubtUndo:
		return string(EffectUndoBegan)
	case s.happened() && d == DoubtRefund:
		return "is done, and may have been given back"
	case s.happened():
		return "is done and stands"
	case d == DoubtRefund:
		return "may have happened, and may have been given back"
	}
	return "may have happened"
}

// question is what a reset that asks about it says of the doubt, "" without one.
func (d Doubt) question() string {
	switch d {
	case DoubtUndo:
		return ", and it " + string(EffectUndoBegan)
	case DoubtRefund:
		return ", and it " + string(EffectMayBeGivenBack)
	}
	return ""
}
