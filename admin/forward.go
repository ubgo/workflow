package admin

import (
	"cmp"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// Effect is one thing a run did or may have done, or a whole run that still runs
// or is gone, in the list of a refusal and of a reset's preview.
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

func effectsOf(es []journal.Effect) []Effect {
	var out []Effect
	for _, e := range es {
		out = append(out, Effect{Run: e.Run, Name: e.Name(), Attempt: e.Attempt, State: e.State, By: e.By, own: cmp.Or(e.Key, "the run")})
	}
	return out
}
