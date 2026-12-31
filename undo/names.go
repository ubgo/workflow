package undo

import (
	"strconv"

	"github.com/ubgo/workflow/journal"
)

// generations is the highest generation the view knows: the current one, or
// a later one a reset from an earlier generation moved to history.
func generations(v journal.View) int {
	n := v.Generation
	for _, s := range v.Past {
		n = max(n, s.Generation)
	}
	return n
}

// place names a call as the run page does: its key, with "g<n>/" in front
// when the run has more than one generation, since each generation numbers
// its calls from 0.
func place(generations, generation int, key string) string {
	if generations <= 1 {
		return key
	}
	return "g" + strconv.Itoa(generation) + "/" + key
}

// namer names calls so no two effects share a name: a call of an older
// attempt of its generation gets "a<n>/" before its key ("a1/mail#0"), since
// a reset runs the same keys again; one Skip then never covers two.
type namer struct {
	gens int
	last map[int]int // the newest attempt of each generation
}

func namerOf(v journal.View) namer {
	n := namer{gens: generations(v), last: map[int]int{v.Generation: max(v.Attempt, 1)}}
	for _, s := range v.Past {
		n.last[s.Generation] = max(n.last[s.Generation], s.Attempt, 1)
	}
	return n
}

// name is a call's name; attempt is 0 for the current stretch.
func (n namer) name(generation, attempt int, key string) string {
	if attempt > 0 && attempt < n.last[generation] {
		key = "a" + strconv.Itoa(attempt) + "/" + key
	}
	return place(n.gens, generation, key)
}
