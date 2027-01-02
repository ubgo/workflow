package admin

import (
	"cmp"
	"context"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/history"
	"github.com/ubgo/workflow/journal"
)

// ResetPlan is the preview of a reset: what runs again, what stays, and the
// effects that run again with nothing to dedupe them.
type ResetPlan struct {
	// Run is the attempt and generation the run was at when the plan was
	// read: send it with the reset (ResetAt) so a run that moved on since
	// is refused.
	Run RunAt `json:"run"`
	// Mark stands for all that the plan shows. Send it with the reset as
	// ResetRequest.Seen, "seen" in the API: a reset that would no longer do just this
	// is refused, also when a child went on meanwhile.
	Mark    string        `json:"mark"`
	From    string        `json:"from"`            // the call it starts at
	Attempt int           `json:"attempt"`         // the attempt the reset would start
	Again   []PlannedCall `json:"again"`           // the calls that run again, in the order they were made
	Kept    []string      `json:"kept"`            // the keys of the calls that stay; Notes names those that are not over and make their next try
	Notes   []string      `json:"notes,omitempty"` // what else to know, such as an effect that is sent twice
	// StillRunning is how many children that the reset starts again or replaces still run.
	// The first notes speak of them. When NotesHidden is set, it still counts them: what they
	// do until they have stopped, with no key, may be done a second time.
	StillRunning int `json:"stillRunning,omitempty"`
	// NotesHidden is how many notes are left out, since the plan read a run the
	// caller may not see and they may name its calls (set by the API).
	NotesHidden int      `json:"notesHidden,omitempty"`
	Unknown     []string `json:"unknown,omitempty"` // calls of older attempts whose outcome nobody knows
	Raises      []string `json:"raises,omitempty"`  // identities whose decline count the reset raises
	// Effects are all that the run, the runs above it and those below did, when
	// it gave something back; EffectsHidden is how many more are of runs the
	// caller may not see (set by the API).
	Effects       []Effect `json:"effects,omitempty"`
	EffectsHidden int      `json:"effectsHidden,omitempty"` // 0 when every effect is shown

	read []workflow.RunID // the other runs the plan was worked out from
}

// ResetPoint is one call that a reset of a failed run may begin at.
type ResetPoint struct {
	From     string         `json:"from"`               // for ResetRequest.From
	KeepDone bool           `json:"keepDone,omitempty"` // for ResetRequest.KeepDone: the children that are done stay
	Child    workflow.RunID `json:"child,omitempty"`    // the failed child of a Spawn; the API leaves out one that the caller may not see
	IsGuess  bool           `json:"isGuess,omitempty"`  // the error of the run does not say that it comes from this call
	Why      string         `json:"why"`                // what failed here, in a sentence
}

// ResetPoints says at which calls a reset of a failed run may begin, the one to take by
// default first. It is none for a run that is not failed, and for one whose own code failed:
// resume that one once the code is corrected. history.ResetPoints has the rules. No point is
// a promise: look at the PlanReset of it, which may refuse.
func (a *Admin) ResetPoints(ctx context.Context, id workflow.RunID) ([]ResetPoint, error) {
	if err := a.need(OpPlanReset); err != nil {
		return nil, err
	}
	r, err := ref(id)
	if err != nil {
		return nil, err
	}
	ps, err := history.ResetPoints(ctx, a.eng.Backend(), r)
	if err != nil {
		return nil, err
	}
	out := make([]ResetPoint, 0, len(ps))
	for _, p := range ps {
		out = append(out, ResetPoint(p))
	}
	return out, nil
}

// PlannedCall is one call a reset runs again.
type PlannedCall struct {
	Key       string         `json:"key"`                 // its position, "charge#0"
	Kind      journal.Kind   `json:"kind"`                // what sort of call it is
	Action    string         `json:"action,omitempty"`    // the action, signal or child flow it names
	NewKey    string         `json:"newKey,omitempty"`    // the key it sends if its input stays the same; "" when it sends none
	RaisesKey bool           `json:"raisesKey,omitempty"` // NewKey is not the key it had last: the other side takes it for a new request
	DependsOn []string       `json:"dependsOn,omitempty"` // calls before it that run again too: they can change its input, and so NewKey
	Status    journal.Status `json:"status"`              // how it stands now
	Unknown   bool           `json:"unknown,omitempty"`   // it may have happened
	NoKey     bool           `json:"noKey,omitempty"`     // sent again with nothing to dedupe it
	EqualTo   []string       `json:"equalTo,omitempty"`   // other calls with the same id and input: a reset can swap their keys
	Signal    string         `json:"signal,omitempty"`    // the kept signal a wait would take now
	Children  []Child        `json:"children,omitempty"`  // the children it starts again
	Ended     time.Time      `json:"ended,omitzero"`      // when it finished
}

// PlanReset says what a reset would do and changes nothing. Give its Mark to Reset in
// req.Seen, and the reset is refused when anything the plan shows has changed since, in
// the run or in a child.
func (a *Admin) PlanReset(ctx context.Context, id workflow.RunID, req journal.ResetRequest) (ResetPlan, error) {
	if err := a.need(OpPlanReset); err != nil {
		return ResetPlan{}, err
	}
	r, err := ref(id)
	if err != nil {
		return ResetPlan{}, err
	}
	if err := checkReset(req); err != nil {
		return ResetPlan{}, err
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
		Notes: p.Notes, StillRunning: p.StillRunning, Unknown: p.Unknown, Raises: p.Raises, Again: []PlannedCall{},
		Effects: effectsOf(p.Effects), read: p.Read, Mark: p.Mark}
	if out.Kept == nil {
		out.Kept = []string{}
	}
	for _, c := range p.Again {
		pc := PlannedCall{Key: c.Key, Kind: c.Kind, Action: c.Action, NewKey: c.NewKey, RaisesKey: c.RaisesKey,
			DependsOn: c.DependsOn, Status: c.Status, Unknown: c.Unknown, NoKey: c.NoKey, EqualTo: c.EqualTo, Signal: c.Signal, Ended: c.Ended}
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
	Run     workflow.RunID      `json:"run,omitempty"`     // the run that did it
	Name    string              `json:"name"`              // the calls that lead to it from the top run, then its own
	Attempt int                 `json:"attempt,omitempty"` // the attempt of the run that did it
	State   journal.EffectState `json:"state"`             // whether it still stands, was given back, or nobody knows
	By      string              `json:"by,omitempty"`      // the compensation that gives it its state

	own string // its name without the calls that lead to its run
}

// Forward is why a reset or a resume was refused that would go back over a
// compensation. No option lets it through: Ways are the ways on.
type Forward struct {
	Why     []string `json:"why,omitempty"`  // what was given back and is in the way
	Effects []Effect `json:"effects"`        // all that was done, and what is known of each; never nil
	Ways    []string `json:"ways,omitempty"` // how to go on, in words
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
