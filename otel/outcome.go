package otel

import (
	"strings"

	"github.com/ubgo/workflow"
)

// outcomeOf names how a try ended, from its error in the saved form a hook
// gets: by its codes, never by its text.
func outcomeOf(err error) Outcome {
	switch {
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
