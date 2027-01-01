package undo

import (
	"github.com/ubgo/workflow/journal"
)

// GivenBack is one thing that the run did, or may have done, and gave back itself, with a
// call made on workflow.Compensating. Undo leaves it alone.
type GivenBack struct {
	// Key is its name, as Result.Undone has it: "charge#0". It is "~body" at the end for
	// work outside any saved call, and "g2" for a whole generation that was pruned.
	Key string `json:"key"`

	// Action is the name of the action that did it, "" for a Run, a body and a
	// generation.
	Action string `json:"action,omitempty"`

	// By is the call that gave it back, by its name, as Skip takes it: "refund#0", or
	// "a1/refund#0" when an earlier attempt made it. When several did, it is the newest
	// one that is known to be done.
	By string `json:"by"`

	// Doubt says why it may be back twice, "" when nothing says so: an earlier try of By got
	// no answer, and no key ties the two. Undo does nothing about it; look at the provider.
	// Of a refund that a child made, when By is its Call, the tries are not looked at.
	Doubt string `json:"doubt,omitempty"`
}

// noteGivenBack notes that the flow gave back what is named path, unless Skip names it.
func (p *planner) noteGivenBack(path, action string, c compensation) {
	p.names[path] = true
	if !p.skip[path] {
		g := GivenBack{Key: path, Action: action, By: p.nameOf(c.call)}
		if p.mayHaveRunTwice[g.By] {
			g.Doubt = "an earlier try of " + g.By + " got no answer, and it sends no key, so it may have been given back twice"
		}
		p.givenBack = append(p.givenBack, g)
	}
}

// noteUnsureRefunds notes the calls of the run that gave something back, done, after a try
// without a key that got no answer.
func (w *runPlanner) noteUnsureRefunds() {
	for _, r := range w.calls {
		if r.Compensates != "" && r.Status == journal.StatusDone && r.Unsure && !r.Keyed {
			w.mayHaveRunTwice[w.path(r.name)] = true
		}
	}
}

// nameOf is the name of a call that gave something back, as Skip takes it. It is of a run
// that is planned already: the run of the effect, or one above it. It
// is "" for no call.
func (p *planner) nameOf(c journal.CallPlace) string {
	r, ok := p.runNames[c.Run]
	if !ok {
		return ""
	}
	return r.prefix + r.namer.name(c.Generation, c.Attempt, c.Key)
}

// runNames names the calls of one run in the whole plan.
type runNames struct {
	prefix string // before the name of each: "" in the target, "pay#0/" in a child
	namer  callNamer
}

// noteGivenBackByName notes the Runs and the bodies of v that its flow, or one above it,
// gave back. The Do calls are noted where they are planned, once for each key.
func (p *planner) noteGivenBackByName(v journal.View, prefix string) {
	names := namerFor(v)
	for _, s := range v.Stands() {
		key := s.Record.Key
		switch {
		case s.Body():
			key = journal.FromBody
		case s.Record.Kind != journal.KindRun || s.Record.Compensates != "":
			continue
		}
		if c := p.compensations.of(v.Run, s.Generation, s.Attempt, s.Record.Key); c.state == journal.UndoneDone {
			p.noteGivenBack(prefix+names.name(s.Generation, max(s.Attempt, 1), key), "", c)
		}
	}
}
