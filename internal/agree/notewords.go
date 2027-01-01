package agree

import (
	"cmp"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/ubgo/workflow/journal"
)

// The notes of a plan that say of one thing what is known of it, in words of their own. Behind the
// name of the child, if any, is the name of the call.
var (
	// ownNote: "child pay#0: g2/charge#0 of attempt 1 is done and stands: ...".
	ownNote = regexp.MustCompile(`^(?:child (\S+): )?(\S+#\d+|the body) of attempt (\d+) ((?:is done|may have)[^:]*): `)
	// anewNote: "child pay#0 becomes a new one: charge#0 of it is done, and is made again under a new key".
	anewNote = regexp.MustCompile(`^child (\S+) becomes a new one: (?:nobody knows whether )?(\S+#\d+|what its body did) of it ` +
		`((?:is done|happened).*), and (?:it )?is made again under a new key`)
	// deletedNote: "generation 1 of attempt 2 was pruned, and something it did stands or may: ...".
	deletedNote = regexp.MustCompile(`^(?:child (\S+): )?generation (\d+) of attempt (\d+) was pruned, and something it did (stands or may[^:]*): `)
)

// The kinds of a note that says too much.
const (
	noteHidesUndo   = "a note of a reset's plan says that something stands, and hides that an undo of it began"
	noteOnGivenBack = "a note of a reset's plan says that something stands or may, and Standings says that it is given back"
	noteDoubts      = "a note of a reset's plan says that something may have been given back, and Standings says that it was not"
)

// holdNoteWords holds what a note says of one thing to Standings.
func holdNoteWords(s *said, note string, say func(kind, name, text string)) {
	var tries []journal.Standing
	var words, name string
	of := func(child, key string, attempt int) {
		name = strings.TrimPrefix(child+"/"+key, "/")
		for _, x := range s.all {
			isIt := x.Record.Key != "" && (x.Record.Key == key || journal.CallName(x.Generations, x.Generation, x.Record.Key) == key)
			if (isIt || x.Body() && !strings.Contains(key, "#")) && !x.Pruned && PathOf(x.Path) == PathOf(child) && cmp.Or(attempt, x.Attempt) == x.Attempt {
				tries = append(tries, x)
			}
		}
	}
	if m := ownNote.FindStringSubmatch(note); m != nil {
		attempt, _ := strconv.Atoi(m[3])
		of(m[1], m[2], attempt)
		words = m[4]
	} else if m := anewNote.FindStringSubmatch(note); m != nil {
		of(m[1], m[2], 0)
		words = m[3]
	} else if m := deletedNote.FindStringSubmatch(note); m != nil {
		name, words = strings.TrimPrefix(m[1]+"/"+"generation "+m[2], "/"), m[4]
		for _, x := range s.all {
			if x.Pruned && PathOf(x.Path) == PathOf(m[1]) && strconv.Itoa(x.Generation) == m[2] && strconv.Itoa(x.Attempt) == m[3] {
				tries = append(tries, x)
			}
		}
	}
	tries = slices.DeleteFunc(tries, func(x journal.Standing) bool { return x.Live || x.Gone })
	began := func(x journal.Standing) bool { return x.UndoBegan }
	switch {
	case len(tries) == 0:
	case !slices.ContainsFunc(tries, isOpen):
		say(noteOnGivenBack, name, note)
	case isDoubted(tries) && !speaksOfDoubt(words):
		say(noteHidesDoubt, name, note)
	case !slices.ContainsFunc(tries, func(x journal.Standing) bool { return isOpen(x) && !began(x) }) && !speaksOfDoubt(words):
		say(noteHidesUndo, name, note)
	case speaksOfDoubt(words) && !slices.ContainsFunc(tries, func(x journal.Standing) bool { return isUnsure(x) || began(x) }):
		say(noteDoubts, name, note)
	}
}
