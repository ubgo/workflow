package otel

import (
	"strings"

	"github.com/ubgo/workflow"
)

// outcomeOf names how a try ended, from what a hook gets: the core's snooze
// mark and the saved error's codes, never its text.
func outcomeOf(r workflow.CallResult) Outcome {
	err := r.Err
	switch {
	case r.Snoozed:
		return OutcomeSnooze
	case err == nil:
		return OutcomeOK
	case workflow.IsPermanent(err):
		return OutcomePermanent
	}
	return OutcomeError
}

// savedCode is the code a saved error was saved under, "" for none. The
// core's rebuilt errors carry it as a method, so nobody parses error text.
func savedCode(err error) string {
	if c, ok := err.(interface{ SavedCode() string }); ok {
		return c.SavedCode()
	}
	return ""
}

// firstLine is an error's first line, for a span's status: a panic's saved
// text holds its whole stack, which stays in the exception event only.
func firstLine(err error) string {
	line, _, _ := strings.Cut(err.Error(), "\n")
	return line
}
