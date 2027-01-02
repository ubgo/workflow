package sentry_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	sentrygo "github.com/getsentry/sentry-go"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/sentry"
)

var errStolen = errors.New("stolen card")

// codedAction fails with a registered code.
type codedAction struct{}

func (codedAction) Name() string                              { return "card.coded" }
func (codedAction) Run(context.Context, card) (string, error) { return "", errStolen }

var coded = workflow.Define("coded", func(ctx workflow.Ctx, in card) (string, error) {
	return workflow.Do(ctx, "charge", codedAction{}, in, workflow.Retry(workflow.RetryPolicy{Attempts: 1}))
})

// spoofKey returns an error of its own that reads as a failed call's, with
// the card where the key stands.
var spoofKey = workflow.Define("spoofKey", func(ctx workflow.Ctx, in card) (string, error) {
	return "", errors.New("card " + in.Number + "#0: declined")
})

// revA and revB are registered error types that decode back.
type revA struct{ N int }

func (e *revA) Error() string { return "rev a" }

type revB struct{ N int }

func (e *revB) Error() string { return "rev b" }

type revAAction struct{}

func (revAAction) Name() string                              { return "card.reva" }
func (revAAction) Run(context.Context, card) (string, error) { return "", &revA{N: 1} }

type revBAction struct{}

func (revBAction) Name() string                              { return "card.revb" }
func (revBAction) Run(context.Context, card) (string, error) { return "", &revB{N: 2} }

// joiningTypes fails two calls with two registered error types and returns
// both errors joined.
var joiningTypes = workflow.Define("joiningTypes", func(ctx workflow.Ctx, in card) (string, error) {
	_, a := workflow.Do(ctx, "charge", revAAction{}, in, workflow.Retry(workflow.RetryPolicy{Attempts: 1}))
	_, b := workflow.Do(ctx, "refund", revBAction{}, in, workflow.Retry(workflow.RetryPolicy{Attempts: 1}))
	return "", errors.Join(a, b)
})

// bothCase is one fault and the event both forms of it must make.
type bothCase struct {
	fl    workflow.Flow[card, string]
	codes *workflow.ErrorCodes
	opts  []sentry.Option
	call  string // the call tag; "" for none
	kind  string // the exception's type
	code  string
}

// bothCases are the faults TestBothForms and TestBothFormsInline run.
func bothCases() []bothCase {
	codes := workflow.NewErrorCodes().MustRegister("cards/stolen", errStolen).MustRegister("cards/lost", errLost)
	if err := workflow.RegisterErrorType[*wrapErr](codes, "cards/wrap"); err != nil {
		panic(err)
	}
	if err := workflow.RegisterErrorType[*revA](codes, "rev/a"); err != nil {
		panic(err)
	}
	if err := workflow.RegisterErrorType[*revB](codes, "rev/b"); err != nil {
		panic(err)
	}
	text := []sentry.Option{sentry.WithErrorText()}
	return []bothCase{
		{fl: job, codes: codes, kind: sentry.TypeError},                                               // a flow's own error
		{fl: panicky, codes: codes, kind: sentry.TypeError},                                           // a flow's panic
		{fl: spoofing, codes: codes, kind: sentry.TypeError},                                          // a flow's own error that looks like a call's
		{fl: spoofKey, codes: codes, kind: sentry.TypeError},                                          // the same, with the card where the key stands
		{fl: coded, codes: codes, call: "charge", kind: sentry.TypeCall, code: "cards/stolen"},        // a coded call error
		{fl: wrappingCall, codes: codes, call: "charge", kind: sentry.TypeCall, code: "cards/stolen"}, // a wrapped call error
		{fl: wrapping, codes: codes, call: "charge", kind: sentry.TypeCall},                           // a wrapped call error with no code
		{fl: joining, codes: codes, call: "charge", kind: sentry.TypeCall, code: "cards/lost+cards/stolen"},
		{fl: joining32, codes: codes, call: "charge", kind: sentry.TypeCall, code: "cards/stolen"},
		{fl: joiningTypes, codes: codes, call: "charge", kind: sentry.TypeCall, code: "rev/a+rev/b"}, // two registered types joined
		{fl: wrapped, codes: codes, call: "charge", kind: sentry.TypeCall, code: "cards/wrap"},       // a type whose JSON does not decode back
		{fl: job, codes: codes, opts: text, kind: sentry.TypeError},
		{fl: wrappedPlain, codes: codes, opts: text, call: "charge", kind: sentry.TypeCall},
		{fl: spoofKey, codes: codes, opts: text, kind: sentry.TypeError},
	}
}

// bothInline runs fl inline and returns the run's event made from what
// RunInline hands its Observer and the one made from the RunError it
// returns.
func bothInline(t *testing.T, c bothCase) (live, rebuilt *sentrygo.Event) {
	t.Helper()
	rep, tr := started(t, c.opts...)
	_, err := workflow.RunInline(context.Background(), c.fl, card{Number: secret}, workflow.Observe(rep.Observer()), workflow.WithErrors(c.codes))
	var re *workflow.RunError
	if !errors.As(err, &re) {
		t.Fatalf("%s: RunInline returned %T %v", c.fl.Name(), err, err)
	}
	for _, e := range flushed(t, rep, tr) {
		if e.Tags[sentry.TagWhat] == "run" {
			live = e
		}
	}
	if live == nil {
		t.Fatalf("%s: no run event", c.fl.Name())
	}
	return live, rebuiltEvent(t, c.fl.Name(), re, c.opts...)
}

// rebuiltEvent is the run's event made from re, as a host that hands over
// the RunError's error and fields would make it.
func rebuiltEvent(t *testing.T, flow string, re *workflow.RunError, opts ...sentry.Option) *sentrygo.Event {
	t.Helper()
	rep, tr := started(t, opts...)
	rep.Observer()(workflow.Observed{Run: "r", Flow: flow, Version: 1, Status: workflow.StatusFailed, Err: re.Err, Call: re.Call, Code: re.Code})
	return flushed(t, rep, tr)[0]
}

// sameEvents checks that both forms of c's fault made c's event, the same
// one, and that neither carries the card or the flow's own text unless
// WithErrorText asked for it.
func sameEvents(t *testing.T, c bothCase, live, rebuilt *sentrygo.Event) {
	t.Helper()
	name := c.fl.Name()
	for _, k := range []string{sentry.TagCall, sentry.TagCode, sentry.TagStatus, sentry.TagFlow} {
		if live.Tags[k] != rebuilt.Tags[k] {
			t.Errorf("%s: tag %s live %q rebuilt %q", name, k, live.Tags[k], rebuilt.Tags[k])
		}
	}
	if live.Tags[sentry.TagCall] != c.call || live.Tags[sentry.TagCode] != c.code {
		t.Errorf("%s: call %q code %q, want %q and %q", name, live.Tags[sentry.TagCall], live.Tags[sentry.TagCode], c.call, c.code)
	}
	if a, b := strings.Join(live.Fingerprint, ","), strings.Join(rebuilt.Fingerprint, ","); a != b {
		t.Errorf("%s: fingerprint live %s rebuilt %s", name, a, b)
	}
	lx, rx := lastException(live), lastException(rebuilt)
	if lx.Type != rx.Type || lx.Value != rx.Value || lx.Type != c.kind {
		t.Errorf("%s: exception live %+v rebuilt %+v, want kind %s", name, lx, rx, c.kind)
	}
	if len(c.opts) > 0 {
		return
	}
	if c.call != "" && !strings.HasPrefix(lx.Value, c.call+"#0: ") {
		t.Errorf("%s: exception %q, want the call's key", name, lx.Value)
	}
	for _, e := range []*sentrygo.Event{live, rebuilt} {
		b, _ := json.Marshal(e)
		if strings.Contains(string(b), secret) || strings.Contains(string(b), "invoice") || strings.Contains(string(b), "smtp") {
			t.Errorf("%s: the event carries error text: %s", name, b)
		}
	}
}

// TestBothFormsInline: one fault makes the same event whether it comes from
// what RunInline hands its Observer or from the RunError it returns: the
// call's key, the code, the status, the exception and the fingerprint. Text
// that reads as a call's key, built from the input, is never sent.
func TestBothFormsInline(t *testing.T) {
	for _, c := range bothCases() {
		live, rebuilt := bothInline(t, c)
		sameEvents(t, c, live, rebuilt)
	}
}

// bothForms runs fl on the engine and returns the run's event made from what
// the engine hands its Observer and the one made from the RunError Result
// returns.
func bothForms(t *testing.T, fl workflow.Flow[card, string], codes *workflow.ErrorCodes, opts ...sentry.Option) (live, rebuilt *sentrygo.Event) {
	t.Helper()
	rep, tr := started(t, opts...)
	runErr := onEngine(t, fl, card{Number: secret}, rep.Observer(), engine.Errors(codes))
	for _, e := range flushed(t, rep, tr) {
		if e.Tags[sentry.TagFlow] == fl.Name() && e.Tags[sentry.TagWhat] == "run" {
			live = e
		}
	}
	var re *workflow.RunError
	if live == nil || !errors.As(runErr, &re) {
		t.Fatalf("%s: live event %v, Result %T", fl.Name(), live, runErr)
	}
	return live, rebuiltEvent(t, fl.Name(), re, opts...)
}

// TestBothForms: one fault makes the same event whether it comes from what
// the engine hands its Observer or from the RunError Result rebuilds from
// the journal: the call's key, the code, the status, the exception and the
// fingerprint. The cases are bothCases, run inline by TestBothFormsInline.
func TestBothForms(t *testing.T) {
	for _, c := range bothCases() {
		live, rebuilt := bothForms(t, c.fl, c.codes, c.opts...)
		sameEvents(t, c, live, rebuilt)
	}
}

// TestBothFormsText: with WithErrorText and no code, the fingerprint hashes the
// whole message without its call keys, so what the engine hands its Observer
// and the RunError Result returns, call keys wrapped inside the flow's own text
// included, are one issue.
func TestBothFormsText(t *testing.T) {
	codes := workflow.NewErrorCodes()
	for _, fl := range []workflow.Flow[card, string]{job, wrappedPlain} {
		live, rebuilt := bothForms(t, fl, codes, sentry.WithErrorText())
		if a, b := strings.Join(live.Fingerprint, ","), strings.Join(rebuilt.Fingerprint, ","); a != b {
			t.Errorf("%s: fingerprint live %s (%q) rebuilt %s (%q)", fl.Name(), a, lastException(live).Value, b, lastException(rebuilt).Value)
		}
		for form, e := range map[string]*sentrygo.Event{"live": live, "rebuilt": rebuilt} {
			if typ := lastException(e).Type; typ != sentry.TypeError && typ != sentry.TypeCall {
				t.Errorf("%s %s: exception type %q, want a kind", fl.Name(), form, typ)
			}
		}
	}
}

// spoofing returns an error of its own whose text looks like a failed call's.
var spoofing = workflow.Define("spoofing", func(ctx workflow.Ctx, in card) (string, error) {
	return "", errors.New("invoice#4411: overdue for " + in.Number)
})

var errLost = errors.New("card lost")

// lostAction fails with another registered code.
type lostAction struct{}

func (lostAction) Name() string                              { return "card.lost" }
func (lostAction) Run(context.Context, card) (string, error) { return "", errLost }

// joining fails two calls and returns both errors joined.
var joining = workflow.Define("joining", func(ctx workflow.Ctx, in card) (string, error) {
	_, a := workflow.Do(ctx, "charge", codedAction{}, in, workflow.Retry(workflow.RetryPolicy{Attempts: 1}))
	_, b := workflow.Do(ctx, "refund", lostAction{}, in, workflow.Retry(workflow.RetryPolicy{Attempts: 1}))
	return "", errors.Join(a, b)
})

// wrappedPlain wraps a call's codeless error in its own text, which a
// fingerprint hashes with WithErrorText.
var wrappedPlain = workflow.Define("wrappedPlain", func(ctx workflow.Ctx, in card) (string, error) {
	_, err := workflow.Run(ctx, "charge", func(context.Context) (string, error) { return "", errDeclined },
		workflow.Retry(workflow.RetryPolicy{Attempts: 1}))
	return "", fmt.Errorf("ctx: %w", err)
})

// joining32 fails 32 calls and returns their errors joined, one chain of 33
// errors with a nil Unwrap under each call error.
var joining32 = workflow.Define("joining32", func(ctx workflow.Ctx, in card) (string, error) {
	var errs []error
	for range 32 {
		_, err := workflow.Do(ctx, "charge", codedAction{}, in, workflow.Retry(workflow.RetryPolicy{Attempts: 1}))
		errs = append(errs, err)
	}
	return "", errors.Join(errs...)
})

// wrappingCall wraps its failed call's error in its own text.
var wrappingCall = workflow.Define("wrappingCall", func(ctx workflow.Ctx, in card) (string, error) {
	_, err := workflow.Do(ctx, "charge", codedAction{}, in, workflow.Retry(workflow.RetryPolicy{Attempts: 1}))
	return "", fmt.Errorf("charging: %w", err)
})

// wrapErr is a registered error type whose JSON does not decode back: its
// Err is an interface.
type wrapErr struct{ Err error }

func (w *wrapErr) Error() string { return "wrapped: " + w.Err.Error() }

type wrapAction struct{}

func (wrapAction) Name() string { return "card.wrap" }
func (wrapAction) Run(context.Context, card) (string, error) {
	return "", &wrapErr{Err: errors.New("inner")}
}

var wrapped = workflow.Define("wrapped", func(ctx workflow.Ctx, in card) (string, error) {
	return workflow.Do(ctx, "charge", wrapAction{}, in, workflow.Retry(workflow.RetryPolicy{Attempts: 1}))
})
