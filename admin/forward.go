package admin

import (
	"cmp"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// Effect is one thing a run did or may have done, or a whole run that still runs
// or is gone, in the list of a refusal and of a reset's preview (design 4.7,
// "After a compensation a run only goes forward").
type Effect struct {
	Run     workflow.RunID      `json:"run,omitempty"`
	Name    string              `json:"name"` // the calls that lead to it from the top run, then its own
	Attempt int                 `json:"attempt,omitempty"`
	State   journal.EffectState `json:"state"`
	By      string              `json:"by,omitempty"` // the compensation that gives it its state

	own string // its name without the calls that lead to its run
}

// Forward is why a reset or a resume was refused that would go back over a
// compensation. No option lets it through: Ways are the ways on.
type Forward struct {
	Why     []string `json:"why,omitempty"`
	Effects []Effect `json:"effects"`
	Ways    []string `json:"ways,omitempty"`
	// Hidden is how many more effects are of runs the caller may not see. Then
	// Why, Ways, By and the way to each run are left out, since they may name
	// those runs' calls.
	Hidden int `json:"hidden,omitempty"`
}

// hiddenForward is the message of a refusal whose list holds runs the caller may
// not see.
const hiddenForward = "a run only goes forward once something of it was given back; some of what was done is in runs you may not see: ask someone who may"

func effectsOf(es []journal.Effect) []Effect {
	var out []Effect
	for _, e := range es {
		out = append(out, Effect{Run: e.Run, Name: e.Name(), Attempt: e.Attempt, State: e.State, By: e.By, own: cmp.Or(e.Key, "the run")})
	}
	return out
}

// effects drops what runs did that the caller may not see, and counts it. A
// hidden run between two shown ones that did nothing itself is not told: its call
// stays in the name of what the run below it did.
func (l *runLinks) effects(es []Effect) (kept []Effect, hidden int) {
	for _, e := range es {
		if l.shown(e.Run) {
			kept = append(kept, e)
		} else {
			hidden++
		}
	}
	if hidden > 0 {
		for i := range kept {
			kept[i].Name, kept[i].By = kept[i].own, ""
		}
	}
	return kept, hidden
}

// forward is a refusal as the caller may see it.
func (l *runLinks) forward(e *journal.ForwardError) Forward {
	es, hidden := l.effects(effectsOf(e.Effects))
	if !l.shown(e.Top) || !l.shown(e.Run) {
		hidden = max(hidden, 1)
	}
	f := Forward{Why: e.Why, Effects: es, Ways: e.Ways, Hidden: hidden}
	if f.Effects == nil {
		f.Effects = []Effect{}
	}
	if hidden > 0 {
		f.Why, f.Ways = nil, nil
	}
	return f
}
