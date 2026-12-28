package engine

import (
	"errors"
	"fmt"

	"github.com/ubgo/workflow"
)

var (
	// ErrUnsupported is returned for an operation the backend has no ability
	// for; the error names the ability.
	ErrUnsupported = workflow.ErrUnsupported
	// ErrWouldStrand refuses a worker under StrictStrand while live runs of
	// one of its flows are pinned to an older version it has no body for.
	ErrWouldStrand = errors.New("engine: live runs are pinned to a version no body here serves")
	// ErrWouldArchive refuses a reset that would move a finished Do to the
	// history while a finished Do saved before the reset point stays.
	ErrWouldArchive = errors.New("engine: the reset would archive a finished call that an earlier one depends on")
	// ErrMovedOn refuses a ResetAt whose run is no longer at the attempt and
	// generation the caller read: the plan it previewed may not hold.
	ErrMovedOn = errors.New("engine: the run moved on since it was read")
)

func unsupported(c Capability) error {
	return fmt.Errorf("%w: the backend has no %q ability", ErrUnsupported, c)
}
