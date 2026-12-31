package undo

import (
	"strconv"

	"github.com/ubgo/workflow/journal"
)

// highestGeneration is the highest generation the view knows: the current one,
// or a later one that a reset from an earlier generation moved to history.
func highestGeneration(v journal.View) int {
	n := v.Generation
	for _, s := range v.Past {
		n = max(n, s.Generation)
	}
	return n
}

// withGeneration names a call as the run page does: its key, with "g<n>/" in
// front when the run has more than one generation, since each generation numbers
// its calls from 0.
func withGeneration(generations, generation int, key string) string {
	if generations <= 1 {
		return key
	}
	return "g" + strconv.Itoa(generation) + "/" + key
}

// callNamer names calls so no two effects share a name: a call of an older
// attempt of its generation gets "a<n>/" before its key ("a1/mail#0"), since
// a reset runs the same keys again; one Skip then never covers two.
type callNamer struct {
	generations   int
	newestAttempt map[int]int // the newest attempt of each generation
}

// namerFor makes the names of v's calls.
func namerFor(v journal.View) callNamer {
	n := callNamer{generations: highestGeneration(v), newestAttempt: map[int]int{v.Generation: max(v.Attempt, 1)}}
	for _, s := range v.Past {
		n.newestAttempt[s.Generation] = max(n.newestAttempt[s.Generation], s.Attempt, 1)
	}
	return n
}

// name is a call's name; attempt is 0 for the current one.
func (n callNamer) name(generation, attempt int, key string) string {
	if attempt > 0 && attempt < n.newestAttempt[generation] {
		key = "a" + strconv.Itoa(attempt) + "/" + key
	}
	return withGeneration(n.generations, generation, key)
}
