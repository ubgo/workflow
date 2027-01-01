package lives

import "testing"

// Two children at one place ask under a key each, and neither gets an answer. The answer to the
// one says nothing of the other.
func TestAnAnswerSettlesOnlyTheDoubtOfItsRequest(t *testing.T) {
	for _, order := range [][2]string{{"first", "second"}, {"second", "first"}} {
		b := &wordBank{
			doubts: map[string]doubt{}, waiting: map[string][]doubt{}, ever: map[string]string{},
			replies: map[string]int{}, lost: map[string]bool{},
		}
		for _, key := range []string{"first", "second", "first"} {
			_ = b.lose("s1/charge", key) // the error is for the body that asks
		}
		b.answers(charge{path: "s1/charge", key: order[0]})
		if b.whyMaybe("s1/charge") == "" {
			t.Errorf("the answer to the %s request settled the doubt about the %s one too", order[0], order[1])
		}
		b.answers(charge{path: "s1/charge", key: order[1]})
		if why := b.whyMaybe("s1/charge"); why != "" {
			t.Errorf("both requests are answered, and %q is in doubt still", why)
		}
	}
}
