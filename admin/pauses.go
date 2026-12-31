package admin

import (
	"context"
	"fmt"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
)

// Pause stops claims of a queue or a flow; backend.PauseTarget{} is the
// default queue. A target naming both is refused by the engine.
func (a *Admin) Pause(ctx context.Context, t backend.PauseTarget) error {
	if err := a.pauseTarget(t); err != nil {
		return err
	}
	return a.eng.Pause(ctx, t)
}

// Unpause lets claims of a paused queue or flow go on.
func (a *Admin) Unpause(ctx context.Context, t backend.PauseTarget) error {
	if err := a.pauseTarget(t); err != nil {
		return err
	}
	return a.eng.Unpause(ctx, t)
}

// pauseTarget checks the pause ability; the engine checks the target.
func (a *Admin) pauseTarget(backend.PauseTarget) error {
	return a.need(OpPause)
}

// PauseState is a paused queue or flow, or the default queue (Default). Over
// HTTP a pause body names exactly one of them, so an empty body pauses
// nothing.
type PauseState struct {
	Queue   string `json:"queue,omitempty"`
	Flow    string `json:"flow,omitempty"`
	Default bool   `json:"default,omitempty"`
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
