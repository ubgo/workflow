package backend

import (
	"context"
)

// PauseTarget names what to pause: a queue or a flow, never both. The zero value
// is the default queue "".
type PauseTarget struct {
	Queue string // the queue to pause; "" with no Flow: the default queue
	Flow  string // the flow to pause; "": it is a queue
}

// Pauser is the interface of CapPause: queues and flows whose runs no worker
// takes for now.
type Pauser interface {
	// SetPaused pauses a target (paused true) or ends the pause. Claims pass over
	// the runs of a paused target; runs can still be started, and passes that run
	// finish. Setting what is set already is no error.
	SetPaused(ctx context.Context, t PauseTarget, paused bool) error
	// Paused lists the paused targets.
	Paused(ctx context.Context) ([]PauseTarget, error)
}
