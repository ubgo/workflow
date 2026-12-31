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

// Cancel ends a run (a running one gets a cancel request).
func (a *Admin) Cancel(ctx context.Context, id workflow.RunID) error {
	r, err := ref(id)
	if err != nil {
		return err
	}
	return a.eng.Cancel(ctx, r)
}

// Resume makes a changed or failed run due again as it stands.
func (a *Admin) Resume(ctx context.Context, id workflow.RunID) error {
	r, err := ref(id)
	if err != nil {
		return err
	}
	return a.eng.Resume(ctx, r)
}

// Reset starts the run's next attempt from one call (journal.FromStart for
// the whole run, journal.FromBody for a plain job).
func (a *Admin) Reset(ctx context.Context, id workflow.RunID, req journal.ResetRequest) error {
	return a.ResetAt(ctx, id, req, RunAt{})
}

// RunAt is the attempt and generation a run was at (engine.RunAt in JSON
// form); zero fields are not checked.
type RunAt struct {
	Attempt    int `json:"attempt,omitempty"`
	Generation int `json:"generation,omitempty"`
}

// ResetAt is Reset of a run that must still be at the attempt and
// generation at (as a preview read them; a zero field is not checked):
// otherwise engine.ErrMovedOn and nothing changes. The engine checks it
// under the operator lease, so nothing moves the run between the check and
// the reset's write.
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

// Move pins a run that has not ended to another version.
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

// Send delivers a signal to a run. value is the signal's JSON; deliveryID,
// when set, makes a second send with the same id a no-op.
func (a *Admin) Send(ctx context.Context, id workflow.RunID, signal string, value json.RawMessage, deliveryID string) error {
	r, err := ref(id)
	if err != nil {
		return err
	}
	if signal == "" {
		return fmt.Errorf("%w: a signal name is needed", workflow.ErrMisuse)
	}
	if len(value) == 0 {
		value = json.RawMessage("null")
	}
	var b bytes.Buffer
	if err := json.Compact(&b, value); err != nil {
		return fmt.Errorf("%w: the signal's value is not JSON", workflow.ErrMisuse)
	}
	return a.eng.Deliver(ctx, r, workflow.Delivery{Signal: signal, Payload: b.Bytes(), ID: deliveryID})
}
