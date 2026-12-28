package otel

import "github.com/ubgo/workflow"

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
