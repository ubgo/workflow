package journal

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// The errors a store or a host returns. The root package re-exports the
// ones an author meets, as the same values.
var (
	// ErrLeaseLost: another worker holds the run; nothing was saved.
	ErrLeaseLost = errors.New("workflow: lease lost: another worker holds the run")

	// ErrWithdrawn is in the error of a Put, beside ErrLeaseLost, whose record takes a
	// signal that the run no longer has: the end of a child that was reset since the pass
	// read it. Nothing was saved. The pass that comes next reads the signals anew.
	ErrWithdrawn = errors.New("workflow: a signal was withdrawn since the pass read it")

	// ErrTooSlow is in the error of a Put, a Settle or the start of a child that carried
	// so much that it did not get through in the time it had, while the store answered
	// others. To send it again helps only on a faster line or with a longer lease. A
	// store never returns it for an outage: a write that failed because the store did
	// not answer may well get through later. One that cannot tell the two apart leaves it
	// out, and so does one whose write may have waited for a lock.
	ErrTooSlow = errors.New("workflow: the write is too big for the time it had")
	// ErrPinned: the run is pinned to a version this body does not run.
	ErrPinned = errors.New("workflow: the run is pinned to another version of this flow")

	// ErrUnsettled: a child is not made again, since only an operator can say
	// what becomes of something it did, or may have done. Nothing was started,
	// and the parent stops as changed.
	ErrUnsettled = errors.New("workflow: a child cannot be made again before an operator said what became of it")

	// ErrPlanChanged: a reset or an undo was asked for with the mark of a plan
	// (ResetRequest.Seen), and what that plan showed has changed since, as when a child
	// charged meanwhile. Nothing was done: plan again, look at it, and use the new mark.
	ErrPlanChanged = errors.New("workflow: what the plan showed has changed since")

	// ErrStopping: a child still runs the attempt its parent's reset ended, so
	// StartChildren could not start it again yet. The call parks: the end of
	// that attempt makes the parent due, and its pass asks again.
	ErrStopping = errors.New("workflow: a child still runs its old attempt")

	// ErrNotFound: the store has no such run or record.
	ErrNotFound = errors.New("workflow: not found")
	// ErrRunEnded: the run is done or cancelled, and takes no change.
	ErrRunEnded = errors.New("workflow: run already ended")
	// ErrNotWaiting: an answer to one wait (AnswerID) came when the run did not wait there
	// any more, or after the deadline of the wait. Nothing was kept. Read the run again,
	// and ask anew if it still has a question.
	ErrNotWaiting = errors.New("workflow: the run does not wait for this answer any more: look at the run again")
	// ErrMisuse: the request can never be right as it is; the message says why.
	ErrMisuse = errors.New("workflow: misuse")
	// ErrDecode: saved bytes do not fit the type that reads them.
	ErrDecode = errors.New("workflow: saved bytes do not decode into this type")
	// ErrUnsupported: the backend lacks what the request needs.
	ErrUnsupported = errors.New("workflow: the backend does not support this")
	// ErrExists: another run holds the key.
	ErrExists = errors.New("workflow: a run with this key exists")
	// ErrKeyConflict: the run with this key or id has another start input. It
	// matches ErrExists too.
	ErrKeyConflict = fmt.Errorf("%w, started with another input", ErrExists)
)

// CodeUnsettled is the code ErrUnsettled is saved under in a run's error: an
// operator has to answer something before the run goes on.
const CodeUnsettled = "unsettled"

// codePermanent is the code of an error that was marked permanent: the provider
// refused, and nothing was done.
const codePermanent = "permanent"

// codeTimeout is the code of an error that says that a time was over: of a try, or of the
// wait for a child.
const codeTimeout = "timeout"

// CodePartial takes the place of the code "permanent" in the error of a failed run
// that did other work which stands, or may, and was not given back: the last call of
// it was refused, and the whole of it was not.
const CodePartial = "partial"

// hasCode reports whether the codes, joined with "+", have this one.
func hasCode(codes, code string) bool { return slices.Contains(strings.Split(codes, "+"), code) }

// IsPartialCode reports whether the codes, joined with "+", have CodePartial.
func IsPartialCode(codes string) bool { return hasCode(codes, CodePartial) }

// AsPartial are the codes, joined with "+", with CodePartial in the place of
// "permanent". Codes without that one stay as they are.
func AsPartial(codes string) string {
	all := strings.Split(codes, "+")
	i := slices.Index(all, codePermanent)
	if i < 0 {
		return codes
	}
	all[i] = CodePartial
	slices.Sort(all)
	return strings.Join(slices.Compact(all), "+")
}

// codeDecode is the code ErrDecode is saved under.
const codeDecode = "decode"

// SavedError is an error as the journal keeps it. No codec seals it, and it
// reaches logs, traces and admin pages.
type SavedError struct {
	Msg  string    `json:"msg"`            // the error's text
	Code string    `json:"code,omitempty"` // the error's codes, joined with "+"
	Type []byte    `json:"type,omitempty"` // a registered error type, encoded as JSON with the code it was saved under
	Call string    `json:"call,omitempty"` // the key of the failed call the error came from, "" for none
	End  *ChildEnd `json:"end,omitempty"`  // a failed Call: how the child ended
	Try  int       `json:"try,omitempty"`  // in Record.TryErrs: which try
	At   time.Time `json:"at,omitzero"`    // in Record.TryErrs: when
}
