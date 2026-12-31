package backend

import (
	"context"
)

// PauseTarget names a queue or a flow.
type PauseTarget struct {
	Queue string
	Flow  string
}

// Pauser is the optional ability CapPause names.
type Pauser interface {
	SetPaused(ctx context.Context, t PauseTarget, paused bool) error
	Paused(ctx context.Context) ([]PauseTarget, error)
}
