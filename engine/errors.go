package engine

import "errors"

var (
	// ErrWouldStrand refuses a worker under StrictStrand while live runs of
	// one of its flows are pinned to an older version it has no body for.
	ErrWouldStrand = errors.New("engine: live runs are pinned to a version no body here serves")
	// ErrMovedOn refuses a ResetAt whose run is no longer at the attempt and
	// generation the caller read: the plan it previewed may not hold.
	ErrMovedOn = errors.New("engine: the run moved on since it was read")
)
