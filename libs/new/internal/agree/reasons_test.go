package agree

import (
	"maps"
	"testing"
)

// The end of one name can be another one: the generation of a child, and that of the run.
func TestTheReasonOfANameIsNotThatOfALongerOne(t *testing.T) {
	names := []string{"again#0/card#0", "again#0/g1", "card#0", "g1"}
	text := "again#0/card#0 (no answer (twice)); again#0/g1 (may be first#0); card#0 (no undo); g1 (pruned; ask)"
	want := map[string]string{"again#0/card#0": "no answer (twice)", "again#0/g1": "may be first#0", "card#0": "no undo", "g1": "pruned; ask"}
	if got := reasonsIn(text, names); !maps.Equal(got, want) {
		t.Errorf("the reasons are %q, want %q", got, want)
	}
}
