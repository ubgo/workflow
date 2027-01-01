package undo

import (
	"cmp"
	"fmt"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// journal.Standings says what a run did or may have done, and which compensation
// covers each effect. Undo keeps no rule of its own for that: it undoes what no
// compensation covers, passes over what was given back, and refuses where nobody
// knows.

// effectPlace is where one effect was made: a call of an attempt or, with no key,
// the body of the attempt or a generation that was pruned. Of a run that the store no longer
// has it is the id alone.
type effectPlace struct {
	run                 journal.RunID
	generation, attempt int
	key                 string
}

// compensations say, for every effect that a run and the runs below it made or may
// have made, what became of the compensation that covers it, its own or that of a
// Call above; "" when none covers it.
type compensations map[effectPlace]compensation

// compensation is what became of one, and the call that is it: by its path, for a
// message, and where it is.
type compensation struct {
	state journal.Undone
	by    string
	call  journal.CallPlace
}

// of is what became of the compensation of the effect at that place.
func (c compensations) of(run journal.RunID, generation, attempt int, key string) compensation {
	return c[effectPlace{run, generation, attempt, key}]
}

// readCompensations reads run and every run below it.
func readCompensations(read journal.ReadRun, run journal.RunID) (compensations, error) {
	c := compensations{}
	err := journal.Standings(read, run, func(s journal.Standing) error {
		if !s.Live {
			c[effectPlace{s.Run, s.Generation, s.Attempt, s.Record.Key}] = compensation{s.Word, s.By, s.ByCall}
		}
		return nil
	})
	return c, err
}

// checkAncestors refuses target, whose own compensations are c, when one above it
// covers an effect in it or below it: undone here, that effect would be undone
// twice. An undo of top, the topmost run, sees every compensation.
func (c compensations) checkAncestors(read journal.ReadRun, target, top journal.RunID) error {
	if top == target {
		return nil
	}
	return journal.Standings(read, top, func(s journal.Standing) error {
		at := effectPlace{s.Run, s.Generation, s.Attempt, s.Record.Key}
		if below, ok := c[at]; !ok || s.Live || s.Word == below.state {
			return nil
		}
		what := "is done"
		if s.Word == journal.UndoneUnknown {
			what = "may or may not have worked"
		}
		of := s.Path + "/" + cmp.Or(s.Record.Key, journal.FromBody)
		if s.Gone {
			of = s.Path + ", which is no longer kept,"
		}
		return fmt.Errorf("%w: a compensation above run %s, under run %s, speaks for %s and %s: undo run %s instead, or its effects are undone twice", workflow.ErrMisuse, target, top, of, what, top)
	})
}

// namesOfStanding names, as the run page does, what v did or may have done in any
// kept attempt and generation, that is wanted and was not given back, each with the
// compensation that may have given it back. key is the call or the body it was done in.
//
// It does not look at Stand.Reached, as the error of a run does. That a later attempt
// ran the same body again says that the work was done then, and not that it was done
// once: what a body does outside a saved call has no key that would make two of them
// one. No undo can take it back either. So a person is asked about each attempt.
func (p *planner) namesOfStanding(v journal.View, wanted func(journal.Stand) bool, key func(journal.Stand) string) (out []namedStand) {
	callNames := namerFor(v)
	for _, s := range v.Stands() {
		if c := p.compensations.of(v.Run, s.Generation, s.Attempt, s.Record.Key); wanted(s) && c.state != journal.UndoneDone {
			out = append(out, namedStand{callNames.name(s.Generation, max(s.Attempt, 1), key(s)), c})
		}
	}
	return out
}

// namedStand is the name of what a run did or may have done, and the compensation that may
// have given it back, zero for none.
type namedStand struct {
	name    string
	covered compensation
}

// bodiesOutsideCalls names every body that worked in no saved call: a plain job,
// or a flow that worked in its body.
func (p *planner) bodiesOutsideCalls(v journal.View) []namedStand {
	return p.namesOfStanding(v, journal.Stand.Body, func(journal.Stand) string { return journal.FromBody })
}

// passedRuns names the Runs: a Run has no undo by its definition, so undo
// passes over it and says so. One that is a compensation is not named.
func (p *planner) passedRuns(v journal.View) []namedStand {
	return p.namesOfStanding(v, func(s journal.Stand) bool {
		return s.Record.Kind == journal.KindRun && s.Record.Compensates == ""
	}, func(s journal.Stand) string { return s.Record.Key })
}
