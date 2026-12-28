package admin

import (
	"errors"
	"net/http"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

// ErrMovedOn is a reset refused because the run is no longer at the
// attempt or generation its preview was read at.
var ErrMovedOn = errors.New("admin: the run moved on since the reset was previewed; preview it again")

// classify maps an operation's error to an HTTP status and an API code. An
// error the library does not name is internal.
func classify(err error) (int, string) {
	switch {
	case errors.Is(err, workflow.ErrUnsupported):
		return http.StatusNotImplemented, CodeUnsupported
	case errors.Is(err, workflow.ErrNotFound):
		return http.StatusNotFound, CodeNotFound
	case errors.Is(err, workflow.ErrMisuse), errors.Is(err, workflow.ErrUnknownSignal), errors.Is(err, workflow.ErrDecode),
		errors.Is(err, workflow.ErrSecret):
		return http.StatusBadRequest, CodeInvalid
	case errors.Is(err, workflow.ErrRunEnded), errors.Is(err, workflow.ErrExists), errors.Is(err, workflow.ErrSkipped),
		errors.Is(err, journal.ErrLeaseLost), errors.Is(err, journal.ErrUnsettled), errors.Is(err, engine.ErrWouldArchive),
		errors.Is(err, engine.ErrWouldStrand), errors.Is(err, ErrMovedOn), errors.Is(err, errPruneTooMany):
		return http.StatusConflict, CodeConflict
	}
	return http.StatusInternalServerError, CodeInternal
}
