package otel

import (
	"context"
	"strings"
	"time"

	"github.com/ubgo/workflow"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// outcomeOf names how a try ended, from what a hook gets: the core's snooze
// mark, the saved error's codes and whether the pass's ctx (the one After
// gets) has ended, never the error's text. The core asks that same ctx right
// after the After: a failure while it is ended is not saved.
func outcomeOf(ctx context.Context, r workflow.CallResult) Outcome {
	err := r.Err
	switch {
	case err != nil && ctx.Err() != nil:
		return OutcomeInterrupted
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

// recordError marks a span that ends at end as failed, unless its try was
// only interrupted, and with WithErrorText puts the error's text on it: the
// whole as an exception event, its first line as the status's description. It
// is the one place error text reaches a span. err is always the saved form,
// never the live error: its text is what the journal keeps, which leaves out
// what a sealing codec hides.
func (i *Instrumentation) recordError(span trace.Span, err error, end time.Time, failed bool) {
	line := ""
	if i.cfg.errorText {
		span.RecordError(err, trace.WithTimestamp(end))
		line = firstLine(err)
	}
	if failed {
		span.SetStatus(codes.Error, line)
	}
}

// firstLine is an error's first line, for a span's status: a panic's saved
// text holds its whole stack, which stays in the exception event only.
func firstLine(err error) string {
	line, _, _ := strings.Cut(err.Error(), "\n")
	return line
}
