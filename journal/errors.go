package journal

import (
	"errors"
	"fmt"
	"time"
)

// The errors a store or a host returns. The root package re-exports the
// ones an author meets, as the same values.
var (
	// ErrLeaseLost: another worker holds the run; nothing was saved.
	ErrLeaseLost = errors.New("workflow: lease lost: another worker holds the run")
	// ErrPinned: the run is pinned to a version this body does not run.
	ErrPinned = errors.New("workflow: the run is pinned to another version of this flow")

	// ErrUnsettled: a child cannot start again, since one of its effects may
	// have been undone and nobody knows. The parent stops as changed.
	ErrUnsettled = errors.New("workflow: a compensation of a child has no known outcome")

	// ErrStopping: a child still runs the attempt its parent's reset ended, so
	// StartChildren could not start it again yet. The call parks: the end of
	// that attempt makes the parent due, and its pass asks again.
	ErrStopping = errors.New("workflow: a child still runs its old attempt")

	ErrNotFound    = errors.New("workflow: not found")
	ErrRunEnded    = errors.New("workflow: run already ended")
	ErrMisuse      = errors.New("workflow: misuse")
	ErrDecode      = errors.New("workflow: saved bytes do not decode into this type")
	ErrUnsupported = errors.New("workflow: the backend does not support this")
	ErrExists      = errors.New("workflow: a run with this key exists")
	ErrKeyConflict = fmt.Errorf("%w, started with another input", ErrExists)
)

// SavedError is an error as the journal keeps it.
type SavedError struct {
	Msg  string    `json:"msg"`
	Code string    `json:"code,omitempty"` // the error's codes, joined with "+"
	Type []byte    `json:"type,omitempty"` // a registered error type, encoded as JSON with the code it was saved under
	Call string    `json:"call,omitempty"` // the key of the failed call the error came from, "" for none
	End  *ChildEnd `json:"end,omitempty"`  // a failed Call: how the child ended
	Try  int       `json:"try,omitempty"`  // in Record.TryErrs: which try
	At   time.Time `json:"at,omitzero"`    // in Record.TryErrs: when
}
