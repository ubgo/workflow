package otel

import (
	"reflect"

	"github.com/ubgo/workflow"
)

// snoozeType is the type of workflow.Snooze's error. The core exports no
// test for it, so its type is compared along the error's tree, as errors.As
// would find it.
var snoozeType = reflect.TypeOf(workflow.Snooze(0))

// outcomeOf names how a try that returned err ended.
func outcomeOf(err error) Outcome {
	switch {
	case err == nil:
		return OutcomeOK
	case isSnooze(err):
		return OutcomeSnooze
	case workflow.IsPermanent(err):
		return OutcomePermanent
	}
	return OutcomeError
}

// isSnooze reports whether err or an error it wraps is a Snooze.
func isSnooze(err error) bool {
	if err == nil {
		return false
	}
	if reflect.TypeOf(err) == snoozeType {
		return true
	}
	switch x := err.(type) {
	case interface{ Unwrap() error }:
		return isSnooze(x.Unwrap())
	case interface{ Unwrap() []error }:
		for _, e := range x.Unwrap() {
			if isSnooze(e) {
				return true
			}
		}
	}
	return false
}
