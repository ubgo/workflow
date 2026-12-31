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
// reaches the same run. The payloads come from the plan. The name of this type is
// saved with the run too, as the writer of its input.
type stepInput struct {
	Action string         `json:"action"`
	Run    workflow.RunID `json:"run"`
	Effect string         `json:"effect"`
}

// undoEffect undoes one effect as a run of its own, named from the effect
// alone: a run already done returns its saved result and undoes nothing
// again, whichever Run call or options reach it; a run that failed is reset
// from its call, which a keyed Do runs again under the same key. Two Run
// calls at once may both reset one failed undo run, so its Undo may run
// twice under one CallKey: an Undoer must be idempotent by that key.
func undoEffect(ctx context.Context, store journal.InlineStore, action Action, e effect) error {
	in := stepInput{Action: e.Action, Run: e.Run, Effect: e.ID}
	fl := workflow.Define(FlowName, func(ctx workflow.Ctx, in stepInput) (bool, error) {
		return workflow.Do(ctx, "undo", undoCall{action: action, store: store, effect: e}, in)
	})
	id := undoRunID(e)
	for {
		from, attempt, err := failedCall(ctx, store, id)
		if err != nil {
			return err
		}
		opts := []workflow.InlineOption{workflow.Store(undoRuns{store, e.Run, id, attempt}), workflow.RunIDOf(id)}
		if from != "" {
			opts = append(opts, workflow.ResetFrom(from))
		}
		if _, err = workflow.RunInline(ctx, fl, in, opts...); !errors.Is(err, errOtherAttempt) {
			return err
		}
	}
}

// errOtherAttempt says that another Run began the undo run again since this one read that
// it had failed. It may be done by now, so this one looks again.
var errOtherAttempt = errors.New("undo: another Run took up the failed undo first")

// undoRuns is the store as an undo run is given it: it says of the new run whose undo
// it is, so that no prune takes it while that run is there. The run is the only note
// that the effect was undone. A reset of the undo run is only for the attempt that was read
// as failed: a later one may have given the effect back, and asked again, a provider may
// answer no, and the run would end as failed.
type undoRuns struct {
	journal.InlineStore
	of      journal.RunID
	id      journal.RunID // the undo run
	attempt int           // the attempt of it that failed
}

func (s undoRuns) Reset(ctx context.Context, run journal.RunID, lease journal.Lease, req journal.ResetRequest) ([]journal.Change, error) {
	if run == s.id { // under the lease of the reset, so nobody else moves the run now
		v, err := s.View(ctx, run)
		if err != nil {
			return nil, err
		}
		if v.Attempt != s.attempt {
			return nil, errOtherAttempt
		}
	}
	return s.InlineStore.Reset(ctx, run, lease, req)
}

func (s undoRuns) Begin(ctx context.Context, req journal.BeginRequest) (journal.Begun, error) {
	if req.Parent == nil { // a child an Undo starts lives with its parent
		req.UndoOf = s.of
	}
	return s.InlineStore.Begin(ctx, req)
}

// Codec is the one of the store (journal.CodecOf), the one thing that a store for
// RunInline may have beside its methods.
func (s undoRuns) Codec() journal.Codec { return journal.CodecOf(s.InlineStore) }

// undoCall is the one call of an undo run: the undo of its effect. It is keyed, so
// a reset of the run sends the same workflow.CallKey to the provider, unless the
// undo said a definite no.
type undoCall struct {
	action Action
	store  journal.InlineStore
	effect effect
}

func (c undoCall) Name() string { return "undo:" + c.effect.Action }
func (undoCall) Keyed() bool    { return true }
func (c undoCall) Run(ctx context.Context, _ stepInput) (bool, error) {
	return true, c.action.undo(ctx, decoder{store: c.store, effect: c.effect}, c.effect.Input, c.effect.Output)
}

// failedCall is the call a failed undo run failed at, to resume it from there, and the
// attempt that did; "" when the run is new, or did not fail at a call.
func failedCall(ctx context.Context, store journal.InlineStore, id workflow.RunID) (key string, attempt int, err error) {
	v, err := store.View(ctx, id)
	if errors.Is(err, journal.ErrNotFound) {
		return "", 0, nil
	}
	if err != nil || v.Status != journal.RunFailed {
		return "", 0, err
	}
	seq := int64(-1)
	for _, r := range v.Records {
		if r.Status == journal.StatusFailed && r.Seq > seq {
			key, seq = r.Key, r.Seq
		}
	}
	return key, v.Attempt, nil
}

// maxRunKey is the longest run id that package workflow takes from an author.
const maxRunKey = 255

// undoRunID names the undo run of one effect: the run that made it, and a
// hash of that run, the effect's key and its record's place in the store.
func undoRunID(e effect) workflow.RunID {
	if id := string(e.Run) + "/" + e.ID; len(id) <= maxRunKey {
		return workflow.RunID(id)
	}
	h := sha256.Sum256([]byte(string(e.Run) + "\x00" + e.ID))
	return workflow.RunID("undo-" + hex.EncodeToString(h[:16]))
}

// undoRun names the run that undoes the effect.
func (e effect) undoRun() workflow.RunRef { return workflow.RunRef{Flow: FlowName, ID: undoRunID(e)} }
