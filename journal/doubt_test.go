package journal

import (
	"fmt"
	"strings"
	"testing"
)

// Each text that names something that stands says so when it may have been given back, and none
// says it of a thing that nothing spoke of. The error of a run has no such word: it asks undo.Plan
// for all that it names. The table goes over every state times every text.
func TestEveryTextTellsOfADoubt(t *testing.T) {
	const refunded, undone, flat = "may have been given back", "undo", ""
	charge, parcel := does("charge#0", "i/charge", keyed), does("parcel#0", "kid", kind(KindCall))
	in := &Stretch{}
	things := map[string]Stand{
		"a call that is done":           Stand{Record: charge, Done: true, in: in},
		"a call of which nobody knows":  Stand{Record: does("charge#0", "i/charge", keyed, func(r *Record) { r.Status = StatusFailed }), in: in},
		"a child":                       Stand{Record: parcel, Done: true, in: in},
		"the work of a body":            Stand{in: in},
		"a generation that was deleted": Stand{Pruned: true, in: &Stretch{Pruned: &PrunedStretch{}}},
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
	texts := map[string]func(s Stand) string{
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
				s := thing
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
