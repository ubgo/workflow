package admin

import (
	"cmp"
	"context"
	"fmt"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// ResetPlan is the preview of a reset: what runs again, what stays, and the
// effects that run again with nothing to dedupe them.
type ResetPlan struct {
	// Run is the attempt and generation the run was at when the plan was
	// read: send it with the reset (ResetAt) so a run that moved on since
	// is refused.
	Run     RunAt         `json:"run"`
	From    string        `json:"from"`
	Attempt int           `json:"attempt"`
	Again   []PlannedCall `json:"again"`
	Kept    []string      `json:"kept"`
	Notes   []string      `json:"notes,omitempty"`
	// NotesHidden is how many notes are left out, since the plan read a run the
	// caller may not see and they may name its calls (set by the API).
	NotesHidden int      `json:"notesHidden,omitempty"`
	Unknown     []string `json:"unknown,omitempty"` // calls of older attempts whose outcome nobody knows
	Raises      []string `json:"raises,omitempty"`  // identities whose decline count the reset raises
	// Effects are all that the run, the runs above it and those below did, when
	// it gave something back; EffectsHidden is how many more are of runs the
	// caller may not see (set by the API).
	Effects       []Effect `json:"effects,omitempty"`
	EffectsHidden int      `json:"effectsHidden,omitempty"`

	read []workflow.RunID // the other runs the plan was worked out from
}

// PlannedCall is one call a reset runs again.
type PlannedCall struct {
	Key       string         `json:"key"`
	Kind      journal.Kind   `json:"kind"`
	Action    string         `json:"action,omitempty"`
	NewKey    string         `json:"newKey,omitempty"`
	DependsOn []string       `json:"dependsOn,omitempty"`
	Status    journal.Status `json:"status"`
	Unknown   bool           `json:"unknown,omitempty"`
	NoKey     bool           `json:"noKey,omitempty"` // sent again with nothing to dedupe it
	EqualTo   []string       `json:"equalTo,omitempty"`
	Signal    string         `json:"signal,omitempty"` // the kept signal a wait would take now
	Children  []Child        `json:"children,omitempty"`
	Ended     time.Time      `json:"ended,omitzero"`
}

// PlanReset previews a reset and changes nothing.
func (a *Admin) PlanReset(ctx context.Context, id workflow.RunID, req journal.ResetRequest) (ResetPlan, error) {
	if err := a.need(OpPlanReset); err != nil {
		return ResetPlan{}, err
	}
	r, err := ref(id)
	if err != nil {
		return ResetPlan{}, err
	}
	if req.From == "" {
		return ResetPlan{}, fmt.Errorf("%w: a reset needs the call to start from (or %s)", workflow.ErrMisuse, journal.FromStart)
	}
	row, err := a.eng.Get(ctx, r)
	if err != nil {
		return ResetPlan{}, err
	}
	p, err := a.eng.PlanReset(ctx, r, req)
	if err != nil {
		return ResetPlan{}, err
	}
	out := ResetPlan{Run: RunAt{Attempt: row.Attempt, Generation: row.Generation}, From: p.From, Attempt: p.Attempt, Kept: p.Kept,
		Notes: p.Notes, Unknown: p.Unknown, Raises: p.Raises, Again: []PlannedCall{}, Effects: effectsOf(p.Effects), read: p.Read}
	if out.Kept == nil {
		out.Kept = []string{}
	}
	for _, c := range p.Again {
		pc := PlannedCall{Key: c.Key, Kind: c.Kind, Action: c.Action, NewKey: c.NewKey, DependsOn: c.DependsOn, Status: c.Status,
			Unknown: c.Unknown, NoKey: c.NoKey, EqualTo: c.EqualTo, Signal: c.Signal, Ended: c.Ended}
		for _, ch := range c.Children {
			pc.Children = append(pc.Children, Child{Run: ch.Run, Record: ch.Record, Detached: ch.Detached})
		}
		out.Again = append(out.Again, pc)
	}
	return out, nil
}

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
