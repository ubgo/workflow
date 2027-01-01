package journal

import (
	"fmt"
	"strings"
	"testing"
)

// Each text that names something that stands says so when it may have been given back, and none
// says it of a thing that nothing spoke of. The table goes over every state times every text.
func TestEveryTextTellsOfADoubt(t *testing.T) {
	const refunded, undone, flat = "may have been given back", "undo", ""
	charge, parcel := does("charge#0", "i/charge", keyed), does("parcel#0", "kid", kind(KindCall))
	things := map[string]struct {
		stand Stand
		only  string // the one text that names it, "" for all
	}{
		"a call that is done":               {Stand{Record: charge, Done: true}, ""},
		"a call of which nobody knows":      {Stand{Record: does("charge#0", "i/charge", keyed, func(r *Record) { r.Status = StatusFailed })}, ""},
		"a child":                           {Stand{Record: parcel, Done: true}, ""},
		"the work of a body":                {Stand{}, ""},
		"a generation that was deleted":     {Stand{Pruned: true, in: &Stretch{Pruned: &PrunedStretch{}}}, ""},
		"a call whose child told of a part": {Stand{Record: parcel, Done: true}, "the error, of what a child told"},
	}
	states := map[string]struct {
		word  Undone
		began bool
		says  string
	}{
		"nothing spoke of it":              {"", false, flat},
		"a refund got no answer":           {UndoneUnknown, false, refunded},
		"its refund is done, and it is":    {UndoneDone, false, refunded}, // in a list all the same: its child did not tell
		"an undo began":                    {"", true, undone},
		"a refund got no answer, and undo": {UndoneUnknown, true, undone},
	}
	inList := func(x remains) string {
		names, _ := View{Instance: "i", Attempt: 1, Generation: 1}.namesOf([]remains{x})
		return strings.Join(names, ", ")
	}
	texts := map[string]func(s Stand) string{
		"the error": func(s Stand) string { return inList(remains{Stand: s, told: toldBelow{all: true, left: LeftStands}}) },
		"the error, of what a child told": func(s Stand) string {
			told := inList(remains{Stand: s, told: toldBelow{all: true, left: LeftStands}})
			return inList(remains{Stand: Stand{Record: parcel, Generation: 1, Attempt: 1, Done: true}, below: []string{told}})
		},
		"the note on older tries": func(s Stand) string {
			if s.Pruned || !s.happened() || s.Record.Kind == KindCall {
				return s.known()
			}
			var o olderTries
			o.add("id", "it", s)
			return strings.Join(o.notes(), "")
		},
		"the note on what is done": func(s Stand) string { return s.known() },
		"the question":             func(s Stand) string { return s.doubt().question() },
		"the note on a new child": func(s Stand) string {
			if s.word.state == UndoneDone && !s.Pruned {
				return string(EffectMayBeGivenBack) // it names nothing that is given back
			}
			return Standing{Run: "kid", Stand: s, Word: s.word.state}.madeAgain(map[string]bool{})
		},
		"the line on a child left behind": func(s Stand) string {
			if s.word.state == UndoneDone {
				return string(EffectMayBeGivenBack) // it is not in that line
			}
			return string(s.state())
		},
	}
	for of, thing := range things {
		for state, c := range states {
			for name, text := range texts {
				if thing.only != "" && thing.only != name {
					continue
				}
				s := thing.stand
				s.Generation, s.Attempt, s.UndoBegan, s.word.state = 1, 1, c.began, c.word
				got, at := text(s), fmt.Sprintf("%s, %s, %s", name, of, state)
				isFlat := !strings.Contains(got, refunded) && !strings.Contains(got, undone)
				switch {
				case c.says == flat && !isFlat:
					t.Errorf("%s: it doubts where nothing spoke of it: %q", at, got)
				case c.says == undone && isFlat, c.says == refunded && !strings.Contains(got, refunded):
					t.Errorf("%s: it hides the doubt: %q", at, got)
				}
			}
		}
	}
}

// Two attempts left the same runs under one name, and a refund of one of them got no answer. The
// name is said once, with the doubt, whichever of the two has it.
func TestANameThatIsSaidOnceKeepsTheDoubt(t *testing.T) {
	spawn := does("ship#0", "", kind(KindSpawn))
	sure := remains{Stand: Stand{Record: spawn, Generation: 1, Attempt: 2, Done: true, in: &Stretch{}}}
	unsure := remains{Stand: Stand{Record: spawn, Generation: 1, Attempt: 1, Done: true, in: &Stretch{}, word: word{state: UndoneUnknown}}}
	for _, left := range [][]remains{{sure, unsure}, {unsure, sure}} {
		names, more := View{Instance: "i", Attempt: 2, Generation: 1}.namesOf(left)
		if len(names) != 1 || more != 0 || !strings.HasSuffix(names[0], "ship#0 (it may have been given back)") && !strings.HasSuffix(names[0], "ship#0 of attempt 1 (it may have been given back)") {
			t.Errorf("the error names %q and %d more", names, more)
		}
	}
}
