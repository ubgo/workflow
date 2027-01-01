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
	// SetPaused pauses a target (paused true) or ends the pause. Claims pass over the runs
	// of a paused target, also those that become due under the pause: started, signalled,
	// woken or resumed then, or left by a dead worker. Runs can still be started, and passes
	// that run finish: it never keeps them from renewing their leases, however many runs it
	// covers. When it returns, the claims that had begun before are over too. After an error
	// it may have done a part: Paused tells, and the same call again does the rest. Setting
	// what is set already is no error.
	SetPaused(ctx context.Context, t PauseTarget, paused bool) error
	// Paused lists the paused targets.
	Paused(ctx context.Context) ([]PauseTarget, error)
}
