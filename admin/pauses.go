package admin

import (
	"context"
	"fmt"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
)

// Pause keeps workers from taking runs of a queue or a flow, until Unpause. Runs
// that a worker has already go on. backend.PauseTarget{} is the default queue. A
// target that names both a queue and a flow is refused with workflow.ErrMisuse.
func (a *Admin) Pause(ctx context.Context, t backend.PauseTarget) error {
	if err := a.need(OpPause); err != nil {
		return err
	}
	return a.eng.Pause(ctx, t)
}

// Unpause lets workers take the runs of a paused queue or flow again.
func (a *Admin) Unpause(ctx context.Context, t backend.PauseTarget) error {
	if err := a.need(OpPause); err != nil {
		return err
	}
	return a.eng.Unpause(ctx, t)
}

// PauseState is a paused queue or flow, or the default queue (Default). Over
// HTTP a pause body names exactly one of them, so an empty body pauses
// nothing.
type PauseState struct {
	Queue   string `json:"queue,omitempty"`   // a queue by its name
	Flow    string `json:"flow,omitempty"`    // every run of a flow, in any queue
	Default bool   `json:"default,omitempty"` // the default queue, which has no name
}

// target is the engine's pause target p names, or an error when it names
// none or more than one.
func (p PauseState) target() (backend.PauseTarget, error) {
	n := 0
	for _, set := range []bool{p.Queue != "", p.Flow != "", p.Default} {
		if set {
			n++
		}
	}
	if n != 1 {
		return backend.PauseTarget{}, fmt.Errorf("%w: a pause names exactly one of a queue, a flow or the default queue", workflow.ErrMisuse)
	}
	return backend.PauseTarget{Queue: p.Queue, Flow: p.Flow}, nil
}

// pauseStateOf is how a pause target is shown.
func pauseStateOf(t backend.PauseTarget) PauseState {
	return PauseState{Queue: t.Queue, Flow: t.Flow, Default: t == backend.PauseTarget{}}
}

// Paused lists the paused queues and flows.
func (a *Admin) Paused(ctx context.Context) ([]PauseState, error) {
	if err := a.need(OpPause); err != nil {
		return nil, err
	}
	ts, err := a.eng.Paused(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]PauseState, 0, len(ts))
	for _, t := range ts {
		out = append(out, pauseStateOf(t))
	}
	return out, nil
}
