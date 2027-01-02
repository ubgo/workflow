package agree

import (
	"slices"
	"testing"
)

// A Skip is to settle what its name leads to and nothing else. What undo then shows as given back was
// not settled by it.
func TestASkipThatSettlesTooMuchOrTooLittleIsHeard(t *testing.T) {
	before := []string{"charge#0", "a1/charge#0", "seat#0"}
	charge, old, seat := &thing{}, &thing{}, &thing{}
	thingOf := map[string]*thing{"charge#0": charge, "a1/charge#0": old, "a2/charge#0": old, "seat#0": seat}
	for name, c := range map[string]struct {
		after, isBack, leaves, takes []string
		isHalf                       bool
	}{
		"just that":                         {after: []string{"a1/charge#0", "seat#0"}},
		"it leaves the thing":               {after: before, leaves: []string{"charge#0"}},
		"it takes another":                  {after: []string{"seat#0"}, takes: []string{"a1/charge#0"}},
		"it takes all":                      {takes: []string{"a1/charge#0", "seat#0"}},
		"the other has a newer name":        {after: []string{"a2/charge#0", "seat#0"}},
		"its tries are asked one by one":    {after: before, isHalf: true},
		"the other is shown as given back":  {after: []string{"seat#0"}, isBack: []string{"a1/charge#0"}},
		"one is shown, and one is gone too": {isBack: []string{"a1/charge#0"}, takes: []string{"seat#0"}},
	} {
		charge.isHalf = c.isHalf
		leaves, takes := skipped(map[string]bool{"charge#0": true}, before, c.after, c.isBack, thingOf)
		if !slices.Equal(leaves, c.leaves) || !slices.Equal(takes, c.takes) {
			t.Errorf("%s: it leaves %q and takes %q, want %q and %q", name, leaves, takes, c.leaves, c.takes)
		}
	}
}
