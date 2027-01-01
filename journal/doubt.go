package journal

// Doubt is why something that stands, or may, is perhaps given back already. Who shows such a
// thing to a person says it too, or that person gives it back once more by hand.
type Doubt string

const (
	NoDoubt     Doubt = ""       // nothing was made to give it back, or that was refused
	DoubtRefund Doubt = "refund" // a compensation speaks of it, and nobody knows whether it gave it back
	DoubtUndo   Doubt = "undo"   // an undo that was to give it back began: undo.Plan says what came of it
)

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
