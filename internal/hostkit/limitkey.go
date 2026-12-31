package hostkit

import (
	"errors"
	"fmt"
	"strings"

	"github.com/ubgo/workflow/journal"
)

// LimitKeyError is a limit key that no run may have, or a key function that gave none. It
// matches ErrMisuse. The same input gives it again, until the code is another.
type LimitKeyError struct{ Err error }

func (e *LimitKeyError) Error() string { return e.Err.Error() }
func (e *LimitKeyError) Unwrap() error { return e.Err }

// CheckLimitKey refuses a limit key that no run may have, at every place that takes one
// with the same text. The empty one is refused since a run that waits for no limit has it.
func CheckLimitKey(key string) error {
	err := CheckText("a limit key", key)
	switch {
	case key == "":
		err = fmt.Errorf("%w: the limit key is empty: for work that has no key of its own, let the function of LimitBy return an id of that work", journal.ErrMisuse)
	case strings.HasPrefix(key, "~"):
		err = fmt.Errorf("%w: limit key %q starts with \"~\", which is the library's", journal.ErrMisuse, key)
	}
	if err == nil {
		return nil
	}
	return &LimitKeyError{Err: err}
}

// IsLimitKeyError reports whether err holds a LimitKeyError.
func IsLimitKeyError(err error) bool { return errors.As(err, new(*LimitKeyError)) }
