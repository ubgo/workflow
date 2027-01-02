package hostkit

import (
	"errors"
	"fmt"
	"slices"
)

// WhyEnded is the error of a call that read a store, with the cause of the caller's ctx
// before it, context.Cause(ctx), once that ctx has ended: a driver may name its own timeout,
// or say only "context canceled". err is returned as it is when cause is nil, when it names
// the cause already, and when it is one of answers: those are what the store found, and no
// ctx cut them off.
func WhyEnded(cause, err error, answers ...error) error {
	if err == nil || cause == nil || errors.Is(err, cause) {
		return err
	}
	if slices.ContainsFunc(answers, func(a error) bool { return errors.Is(err, a) }) {
		return err
	}
	return fmt.Errorf("%w: %w", cause, err)
}
