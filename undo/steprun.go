package undo

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// stepInput is what an undo run of one effect saves as its input: only what
// never changes for that effect, so a later plan that reaches it again (the
// target was reset since, or a newer success under the same key came back)
// reaches the same run. The payloads come from the plan.
type stepInput struct {
	Action string         `json:"action"`
	Run    workflow.RunID `json:"run"`
	Effect string         `json:"effect"`
}

// undoStep undoes one effect as a run of its own, named from the effect
// alone: a run already done returns its saved result and undoes nothing
// again, whichever Run call or options reach it; a run that failed is reset
// from its call, which a keyed Do runs again under the same key. Two Run
// calls at once may both reset one failed undo run, so its Undo may run
// twice under one CallKey: an Undoer must be idempotent by that key.
func undoStep(ctx context.Context, store journal.InlineStore, a Action, s step) error {
	in := stepInput{Action: s.Action, Run: s.Run, Effect: s.ID}
	fl := workflow.Define(FlowName, func(ctx workflow.Ctx, in stepInput) (bool, error) {
		return workflow.Do(ctx, "undo", stepAction{a: a, store: store, s: s}, in)
	})
	id := stepRunID(s)
	opts := []workflow.InlineOption{workflow.Store(store), workflow.RunIDOf(id)}
	from, err := failedAt(ctx, store, id)
	if err != nil {
		return err
	}
	if from != "" {
		opts = append(opts, workflow.ResetFrom(from))
	}
	_, err = workflow.RunInline(ctx, fl, in, opts...)
	return err
}

// stepAction calls one effect's undo. It is keyed: a reset of its run sends
// the same workflow.CallKey to the provider unless the undo said a definite no.
type stepAction struct {
	a     Action
	store journal.InlineStore
	s     step
}

func (x stepAction) Name() string { return "undo:" + x.s.Action }
func (stepAction) Keyed() bool    { return true }
func (x stepAction) Run(ctx context.Context, _ stepInput) (bool, error) {
	return true, x.a.undo(ctx, decoder{store: x.store, s: x.s}, x.s.Input, x.s.Output)
}

// failedAt is the call a failed undo run failed at, to resume it from there;
// "" when the run is new, or did not fail at a call.
func failedAt(ctx context.Context, store journal.InlineStore, id workflow.RunID) (string, error) {
	v, err := store.View(ctx, id)
	if errors.Is(err, journal.ErrNotFound) {
		return "", nil
	}
	if err != nil || v.Status != journal.RunFailed {
		return "", err
	}
	key, seq := "", int64(-1)
	for _, r := range v.Records {
		if r.Status == journal.StatusFailed && r.Seq > seq {
			key, seq = r.Key, r.Seq
		}
	}
	return key, nil
}

// maxRunKey is the longest run id an author may give (the root's run key
// rule).
const maxRunKey = 255

// stepRunID names the undo run of one effect: the run that made it, and a
// hash of that run, the effect's key and its record's place in the store.
func stepRunID(s step) workflow.RunID {
	if id := string(s.Run) + "/" + s.ID; len(id) <= maxRunKey {
		return workflow.RunID(id)
	}
	h := sha256.Sum256([]byte(string(s.Run) + "\x00" + s.ID))
	return workflow.RunID("undo-" + hex.EncodeToString(h[:16]))
}

// undoRun names the run that undoes the step's effect.
func (s step) undoRun() workflow.RunRef { return workflow.RunRef{Flow: FlowName, ID: stepRunID(s)} }
