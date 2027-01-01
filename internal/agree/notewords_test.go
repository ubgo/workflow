package agree

import (
	"slices"
	"testing"

	"github.com/ubgo/workflow/journal"
)

// Each note of a plan that says of one thing what is known of it is held to Standings: a doubt that it
// leaves out is heard, and one that it makes up.
func TestTheWordsOfANoteAreHeld(t *testing.T) {
	at := func(path, key string, word journal.Undone, undoBegan bool) journal.Standing {
		x := journal.Standing{Path: path, Generations: 1, Word: word}
		x.Generation, x.Attempt, x.Record.Key, x.UndoBegan, x.Done = 1, 1, key, undoBegan, true
		return x
	}
	deleted := at("", "", journal.UndoneUnknown, false)
	deleted.Pruned = true
	charge := func(word journal.Undone, undoBegan bool) journal.Standing { return at("", "charge#0", word, undoBegan) }
	below := func(word journal.Undone) journal.Standing { return at("pay#0", "charge#0", word, false) }
	const (
		flat   = "charge#0 of attempt 1 is done and stands: made again, it goes out under another key and happens a second time"
		unsure = "charge#0 of attempt 1 is done, and may have been given back: made again, it goes out under another key and happens a second time"
		undone = "charge#0 of attempt 1 may have been given back by an undo (undo.Plan tells): made again, it goes out under another key"
		anew   = "child pay#0 becomes a new one: charge#0 of it is done, and is made again under a new key"
		line   = "generation 1 of attempt 1 was pruned, and something it did stands or may"
	)
	for _, c := range []struct {
		note string
		is   journal.Standing
		want string
	}{
		{flat, charge("", false), ""},
		{flat, charge(journal.UndoneUnknown, false), noteHidesDoubt},
		{flat, charge("", true), noteHidesUndo},
		{flat, charge(journal.UndoneDone, false), noteOnGivenBack},
		{unsure, charge(journal.UndoneUnknown, false), ""},
		{unsure, charge("", false), noteDoubts},
		{undone, charge("", true), ""},
		{"child pay#0: " + flat, below(journal.UndoneUnknown), noteHidesDoubt},
		{"child pay#0: " + flat, charge(journal.UndoneUnknown, false), ""}, // that is of another run
		{anew, below(journal.UndoneUnknown), noteHidesDoubt},
		{anew, below(""), ""},
		{"child pay#0 becomes a new one: charge#0 of it is done (it may have been given back), and is made again under a new key", below(journal.UndoneUnknown), ""},
		{line + ": with the input it had", deleted, noteHidesDoubt},
		{line + " (it may have been given back): with the input it had", deleted, ""},
	} {
		var got, want []string
		if c.want != "" {
			want = []string{c.want}
		}
		holdNoteWords(&said{all: []journal.Standing{c.is}}, c.note, func(kind, _, _ string) { got = append(got, kind) })
		if !slices.Equal(got, want) {
			t.Errorf("%q, and Standings says %q, an undo began %v: the check says %q, want %q", c.note, c.is.Word, c.is.UndoBegan, got, want)
		}
	}
}
