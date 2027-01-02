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

// undoEffect undoes one effect as a run of its own, named from the effect alone: a run
// already done returns its saved result and undoes nothing again, whichever Run call or
// options reach it. One that stopped in any other way after its call was done undid the
// effect too, and is left as it is. Any other that failed is reset from its call, which a
// keyed Do runs again under the same key. Two Run calls at once may both reset one failed
// undo run, so its Undo may run twice under one CallKey: an Undoer must be idempotent by
// that key.
func undoEffect(ctx context.Context, store journal.InlineStore, action Action, e effect) error {
	in := stepInput{Action: e.Action, Run: e.Run, Effect: e.ID}
	fl := workflow.Define(FlowName, func(ctx workflow.Ctx, in stepInput) (bool, error) {
		return workflow.Do(ctx, undoID, undoCall{action: action, effect: e}, in)
	})
	id := undoRunID(e)
	read := func(run journal.RunID) (journal.View, error) { return store.View(ctx, run) }
	for {
		last, err := readUndoRun(read, id)
		if err != nil || last.undone && last.stopped {
			return err
		}
		opts := []workflow.InlineOption{workflow.Store(undoRuns{store, e.Run, id, last.attempt}), workflow.RunIDOf(id)}
		if last.from != "" {
			opts = append(opts, workflow.ResetFrom(last.from))
		}
		_, err = workflow.RunInline(ctx, fl, in, opts...)
		if err == nil {
			return nil
		}
		if errors.Is(err, errOtherAttempt) {
			continue
		}
		if now, readErr := readUndoRun(read, id); readErr == nil && now.undone {
			return nil // it gave the effect back, whatever became of the run after that
		}
		return err
	}
}

// undoID is the id of the one call of an undo run, and undoKey its key.
const (
	undoID  = "undo"
	undoKey = undoID + "#0"
)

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
	effect effect
}

func (c undoCall) Name() string { return "undo:" + c.effect.Action }
func (undoCall) Keyed() bool    { return true }
func (c undoCall) Run(ctx context.Context, _ stepInput) (bool, error) {
	return true, c.action.undo(ctx, c.effect)
}

// undoRunState is what became of an undo run so far; the zero value: it is not there.
type undoRunState struct {
	undone  bool // the effect was undone: the run is done, or its call is, whatever the run came to after it
	began   bool // its call was made, or may have been, and nobody knows that it did nothing
	stopped bool // no pass runs it any more
	status  journal.RunStatus
	from    string // the call it failed at, to resume it from there; "" when it did not fail at one
	attempt int    // the attempt that failed
}

// readUndoRun reads the undo run id. That one is the only note that its effect was undone,
// so Run and Plan both ask here. The call of it says so, and not the run alone: a run may
// fail after its call, when a codec refuses its result for good, or be cancelled after it.
func readUndoRun(read journal.ReadRun, id workflow.RunID) (undoRunState, error) {
	v, err := read(id)
	if errors.Is(err, journal.ErrNotFound) {
		return undoRunState{}, nil
	}
	if err != nil {
		return undoRunState{}, err
	}
	failed := v.Status == journal.RunFailed
	out := undoRunState{undone: v.Status == journal.RunDone, stopped: v.Status.Stopped(), status: v.Status}
	out.began = !out.stopped || len(v.Stands()) > 0
	if failed {
		out.attempt = v.Attempt
	}
	seq := int64(-1)
	for _, r := range v.Records {
		out.undone = out.undone || r.Key == undoKey && r.Status == journal.StatusDone
		if failed && r.Status == journal.StatusFailed && r.Seq > seq {
			out.from, seq = r.Key, r.Seq
		}
	}
	return out, nil
}

// stuck says why Run cannot bring the undo run to its end, and the way out, "" when it can.
func (s undoRunState) stuck() string {
	const byHand = "ask the provider what became of it, since its call may have been cut off, give back by hand what still stands, and name this effect in Skip"
	switch {
	case s.undone:
	case s.status == journal.RunCancelled:
		return "its undo run was cancelled before it gave this back, and Run stops here with that error: " + byHand
	case s.status == journal.RunChanged:
		return "its undo run stopped as changed before it gave this back, and Run stops here: finish it with the version of package undo that began it, or " + byHand
	}
	return ""
}

// wayOut is out, the way out of a refusal of the effect that the undo run was to give back, with
// what came of that run first: who gives it back by hand and does not know may do it once more.
func (s undoRunState) wayOut(out string) string {
	stuck := s.stuck()
	switch {
	case s.undone:
		return undoneBefore
	case stuck != "":
		return "an undo of it began, and " + stuck
	case s.began:
		return "an undo of it began, and nobody knows whether that gave it back, so ask the provider first: " + out
	}
	return out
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
