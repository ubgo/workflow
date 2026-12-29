package undo

import (
	"cmp"
	"fmt"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// What of a run stands or may, and which compensation speaks for it, is
// journal.Standings's to say (design 4.7, "What may stand" and "What a word
// speaks for"). Undo keeps no rule of its own: it undoes what no word speaks
// for, passes over what was given back and refuses what nobody knows.

// spot is where one effect sits: a call of an attempt, or with no key its
// body, or the pruned generation it was in.
type spot struct {
	run                 journal.RunID
	generation, attempt int
	key                 string
}

// word is what is known of one effect's compensations.
type word struct {
	undone journal.Undone // its own compensation's outcome, or one's of a Call above; "" when none speaks for it
	own    bool           // the run gave it back itself, so a reset sends it under a new key
}

// words are the words on everything that stands or may in a run and below it.
type words map[spot]word

func (w words) of(run journal.RunID, generation, attempt int, key string) word {
	return w[spot{run, generation, attempt, key}]
}

func wordsOf(read journal.ReadRun, run journal.RunID) (words, error) {
	w := words{}
	err := journal.Standings(read, run, func(s journal.Standing) error {
		if !s.Live && !s.Gone {
			w[spot{s.Run, s.Generation, s.Attempt, s.Record.Key}] = word{s.Word, s.GivenBack}
		}
		return nil
	})
	return w, err
}

// spokenAbove refuses target, whose words are w, when a compensation above it
// speaks for an effect in it or below it: undone here, that effect would be
// undone twice. Undo of top, the topmost run, knows what each word covers.
func (w words) spokenAbove(read journal.ReadRun, target, top journal.RunID) error {
	if top == target {
		return nil
	}
	return journal.Standings(read, top, func(s journal.Standing) error {
		at := spot{s.Run, s.Generation, s.Attempt, s.Record.Key}
		if below, ok := w[at]; !ok || s.Live || s.Gone || s.Word == below.undone {
			return nil
		}
		what := "is done"
		if s.Word == journal.UndoneUnknown {
			what = "may or may not have worked"
		}
		return fmt.Errorf("%w: a compensation above run %s, under run %s, speaks for %s and %s: undo run %s instead, or its effects are undone twice", workflow.ErrMisuse, target, top, s.Path+"/"+cmp.Or(s.Record.Key, journal.FromBody), what, top)
	})
}

// standsWhere names what stands or may stand in v, in any kept attempt and
// generation, that is wanted and was not given back, as the run page names it:
// key is a stand's call, or its body.
func (p *planner) standsWhere(v journal.View, wanted func(journal.Stand) bool, key func(journal.Stand) string) (names []string) {
	n := namerOf(v)
	for _, s := range v.Stands() {
		if wanted(s) && p.words.of(v.Run, s.Generation, s.Attempt, s.Record.Key).undone != journal.UndoneDone {
			names = append(names, n.name(s.Generation, max(s.Attempt, 1), key(s)))
		}
	}
	return names
}

// bodies names every body whose work is in no saved call: a plain job, or a
// flow that worked in its body.
func (p *planner) bodies(v journal.View) []string {
	return p.standsWhere(v, journal.Stand.Body, func(journal.Stand) string { return journal.FromBody })
}

// passedRuns names the Runs: a Run has no undo by its definition, so undo
// passes over it and says so. One that is a compensation is not named.
func (p *planner) passedRuns(v journal.View) []string {
	return p.standsWhere(v, func(s journal.Stand) bool {
		return s.Record.Kind == journal.KindRun && s.Record.Compensates == ""
	}, func(s journal.Stand) string { return s.Record.Key })
}
