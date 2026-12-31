package lives

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// drawn is what one attempt has behind a call: the action, the provider it asks, and what it
// says of itself. Each attempt draws anew, as if a release came before each.
type drawn struct {
	name    string // what is behind the name of the call: "", newAction for a new name, movedAction for another provider
	keyed   bool   // it sends its key
	promise string // promiseReads or promiseNothing: it moves no money
}

func (d drawn) String() string {
	say := "the action" + d.name
	if !d.keyed {
		say += ", without a key"
	}
	if d.promise != "" {
		say += ", which " + d.promise
	}
	return say
}

// movedAction ends the name of an action that asks another provider.
const movedAction = "-moved"

// madeIn is the attempt that made the call: an earlier one when a reset kept it.
func (m *wordLife) madeIn(at place, call string) int {
	v, err := m.read(at.run)
	if err != nil {
		m.Fatal(err, m.log)
	}
	if i := slices.IndexFunc(v.Records, func(r journal.Record) bool { return r.Key == call+"#0" }); i >= 0 {
		return v.Records[i].Attempt
	}
	return at.attempt
}

// drawID names the call as the attempt made it.
func drawID(at place, call string, attempt int) string {
	return fmt.Sprintf("%s %s %d", at.run, at.at(call), attempt)
}

// draw is what the attempt that makes the call has behind it. A call that a reset kept has
// what the attempt had that made it.
func (m *wordLife) draw(at place, s wordStep, call string) drawn {
	attempt, path := m.madeIn(at, call), at.at(call)
	id := drawID(at, call, attempt)
	if d, ok := m.draws[id]; ok {
		return d
	}
	d := drawn{keyed: true}
	if first, ok := m.behind[attempt]; ok && call == s.id && at.gen == 1 {
		m.draws[id] = first
		m.say("  %s in attempt %d: %v", path, attempt, first)
		if attempt > 1 {
			m.doubt(path, "an action that changed")
		}
		return first
	}
	switch x := m.r.Intn(12); {
	case x < 5:
	case x < 7:
		d.name = movedAction
	case x < 8:
		d.name = newAction
	case x < 10:
		d.keyed = false
	case call == s.id: // a refund that moves no money is none
		d.promise, d.keyed = pick(m.r, promiseReads, promiseNothing), m.r.Intn(2) == 0
	}
	m.draws[id] = d
	m.say("  %s in attempt %d: %v", path, attempt, d)
	if attempt > 1 {
		m.count["an attempt with a draw of its own"]++
		m.doubt(at.at(s.id), "an action that changed")
	}
	return d
}

// drawnAct is the action that the attempt drew for the step.
func (m *wordLife) drawnAct(at place, s wordStep) workflow.Action[string, string] {
	d := m.draw(at, s, s.id)
	c := charge{path: at.at(s.id), run: at.run, what: s.what, desk: s.id, gen: at.gen, try: at.attempt}
	if d.name == movedAction {
		c.desk += movedAction
	}
	return bankAct{name: s.what + d.name, promise: d.promise, provider: provider{d.keyed, func(ctx context.Context, _ string) (string, error) {
		if d.promise != "" {
			told, isNamed := m.next[at.attempt]
			if delete(m.next, at.attempt); isNamed && told == declines || !isNamed && m.r.Intn(2) == 0 {
				m.say("  %s at %s: a look, declined", s.what, c.path)
				return "", errNo
			}
			return "", nil
		}
		if d.keyed {
			c.key = callKey(ctx)
		}
		return m.ask(c)
	}}}
}

// byHand is a person who gives a charge back by hand before the undo, and names it to
// undo.Skip with some name that the run has for the call. It returns the name, or "". Only a
// charge is taken that is all that was ever done, or may have been, by that call: whatever
// the name, undo may not give it back again.
func (m *wordLife) byHand(skip []string) string {
	plan, err := undo.Plan(bg, m.coded(m.st), m.id, m.actions(), undo.Skip(skip...))
	if err != nil {
		return ""
	}
	var mine []*charge
	for _, c := range m.standing("") {
		alone := !slices.ContainsFunc(m.charges, func(o *charge) bool { return o != c && o.path == c.path })
		if alone && !m.lost[c.path] && slices.ContainsFunc(plan.Effects, func(e undo.PlannedEffect) bool { return !e.Undone && pathOf(e.Key) == c.path }) {
			mine = append(mine, c)
		}
	}
	if len(mine) == 0 {
		return ""
	}
	c := mine[m.deaths.Intn(len(mine))]
	_, err = undo.Plan(bg, m.coded(m.st), m.id, m.actions(), undo.Skip(append(slices.Clone(skip), "no such name")...))
	if !errors.Is(err, workflow.ErrMisuse) {
		m.lie("undo takes a name that the run does not have", "%v", err)
		return ""
	}
	_, list, _ := strings.Cut(err.Error(), "the names there are: ")
	names := slices.DeleteFunc(strings.Split(list, ", "), func(name string) bool { return pathOf(name) != c.path })
	if len(names) == 0 {
		return ""
	}
	name := names[m.deaths.Intn(len(names))]
	c.back++
	m.count["a person gave a charge back and named it"]++
	m.say("a person gives charge %d of %s back, and names %s of %v", slices.Index(m.charges, c), c.path, name, names)
	if _, err = undo.Plan(bg, m.coded(m.st), m.id, m.actions(), undo.Skip(append(slices.Clone(skip), name)...)); !errors.Is(err, workflow.ErrMisuse) {
		return name
	}
	m.count["a name that settles nothing is refused"]++
	m.say("undo refuses the name: %v", err)
	i := slices.IndexFunc(plan.Effects, func(e undo.PlannedEffect) bool { return !e.Undone && pathOf(e.Key) == c.path })
	return plan.Effects[i].Key
}
