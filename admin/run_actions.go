package admin

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

// ref is a run named by its id; an empty id is misuse.
func ref(id workflow.RunID) (workflow.RunRef, error) {
	if id == "" {
		return workflow.RunRef{}, fmt.Errorf("%w: a run id is needed", workflow.ErrMisuse)
	}
	return workflow.RunRef{ID: id}, nil
}

// Cancel ends a run for good. One that a worker runs now only gets the request,
// and ends when its calls have returned (RunDetail.CancelWait says which). A run
// that is done or cancelled returns workflow.ErrRunEnded.
func (a *Admin) Cancel(ctx context.Context, id workflow.RunID) error {
	r, err := ref(id)
	if err != nil {
		return err
	}
	return a.eng.Cancel(ctx, r)
}

// Resume lets a failed or changed run go on as it stands, once its cause is
// fixed. No finished call runs again, and a call that failed for good gives its
// saved error again: to make it again, use Reset. A plain job is refused with
// workflow.ErrMisuse, since it saved nothing to go on from: Reset it.
func (a *Admin) Resume(ctx context.Context, id workflow.RunID) error {
	r, err := ref(id)
	if err != nil {
		return err
	}
	return a.eng.Resume(ctx, r)
}

// Reset runs a part of a run again, from one call on: the calls before it stay,
// and it and all after it are made again. journal.FromStart is the whole run,
// journal.FromBody a plain job. Look at PlanReset first: it lists the effects
// that would happen twice. A reset that would go back over something the run
// gave back returns a *journal.ForwardError.
func (a *Admin) Reset(ctx context.Context, id workflow.RunID, req journal.ResetRequest) error {
	return a.ResetAt(ctx, id, req, RunAt{})
}

// RunAt is the attempt and generation a run was at (engine.RunAt in JSON
// form); zero fields are not checked.
type RunAt struct {
	Attempt    int `json:"attempt,omitempty"`    // counts the resets, from 1
	Generation int `json:"generation,omitempty"` // counts the times it went on as new, from 1
}

// ResetAt is Reset of a run that must still be at the attempt and
// generation at (as a preview read them; a zero field is not checked):
// otherwise engine.ErrMovedOn and nothing changes. The engine checks it
// under the operator lease, so nothing moves the run between the check and
// the reset's write. It does not notice a child that went on: req.Seen does.
func (a *Admin) ResetAt(ctx context.Context, id workflow.RunID, req journal.ResetRequest, at RunAt) error {
	r, err := ref(id)
	if err != nil {
		return err
	}
	if err := checkReset(req); err != nil {
		return err
	}
	return a.eng.ResetAt(ctx, r, req, engine.RunAt(at))
}

// checkReset refuses a reset that does not say where it starts.
func checkReset(req journal.ResetRequest) error {
	if req.From == "" {
		return fmt.Errorf("%w: a reset needs the call to start from (or %s)", workflow.ErrMisuse, journal.FromStart)
	}
	return nil
}

// Move pins a run that has not ended to another version of its flow, whose body
// runs it from then on. Use it when the code of its own version is gone, then
// Resume the run. A version that no live worker serves is refused with
// workflow.ErrMisuse. A body that makes other calls than the run saved stops it
// as changed again, with nothing repeated.
func (a *Admin) Move(ctx context.Context, id workflow.RunID, version int) error {
	if err := a.need(OpMove); err != nil {
		return err
	}
	r, err := ref(id)
	if err != nil {
		return err
	}
	if version < 1 {
		return fmt.Errorf("%w: a version is 1 or more", workflow.ErrMisuse)
	}
	return a.eng.Move(ctx, r, version)
}

// Send delivers a signal to a run. value is the signal's JSON, null for one that carries
// nothing; an empty one is workflow.ErrMisuse, since somebody forgot it.
// deliveryID, when set, makes a second send with the same id a no-op. To answer a wait
// that a person was shown, give its SignalWait.AnswerID: an answer that comes too late is
// then refused with journal.ErrNotWaiting, and not kept for the next wait. A signal
// that the flow does not accept returns workflow.ErrUnknownSignal, but only when
// this process has the flow's body to ask; otherwise it is kept with the run and
// never taken. What its type cannot read is workflow.ErrDecode, by the same body, such as one
// without a field that is `workflow:"required"`; see Deliver of engine.Engine.
func (a *Admin) Send(ctx context.Context, id workflow.RunID, signal string, value json.RawMessage, deliveryID string) error {
	r, err := ref(id)
	if err != nil {
		return err
	}
	if signal == "" {
		return fmt.Errorf("%w: a signal name is needed", workflow.ErrMisuse)
	}
	if len(value) == 0 {
		return fmt.Errorf("%w: signal %s has no value: give its JSON, null when it carries nothing", workflow.ErrMisuse, signal)
	}
	var b bytes.Buffer
	if err := json.Compact(&b, value); err != nil {
		return fmt.Errorf("%w: the signal's value is not JSON", workflow.ErrMisuse)
	}
	return a.eng.Deliver(ctx, r, workflow.Delivery{Signal: signal, Payload: b.Bytes(), ID: deliveryID})
}
