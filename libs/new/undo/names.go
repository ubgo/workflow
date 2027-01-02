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
	return journal.CallName(n.generations, generation, key)
}
