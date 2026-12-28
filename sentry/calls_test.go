package sentry_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	sentrygo "github.com/getsentry/sentry-go"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/codec"
	"github.com/ubgo/workflow/sentry"
)

// refusing is a child that refuses its card in its own error text, or
// panics with it when the number ends in 1.
var refusing = workflow.Define("refusing", func(ctx workflow.Ctx, in card) (string, error) {
	if strings.HasSuffix(in.Number, "1") {
		panic("card " + in.Number + " refused")
	}
	return "", fmt.Errorf("card %s refused", in.Number)
})

// paying calls refusing with its card.
var paying = workflow.Define("paying", func(ctx workflow.Ctx, in card) (string, error) {
	return workflow.Call(ctx, "pay", refusing, in)
})

var errStolen = errors.New("stolen card")

// codedAction fails with a registered code.
type codedAction struct{}

func (codedAction) Name() string                              { return "card.coded" }
func (codedAction) Run(context.Context, card) (string, error) { return "", errStolen }

var coded = workflow.Define("coded", func(ctx workflow.Ctx, in card) (string, error) {
	return workflow.Do(ctx, "charge", codedAction{}, in, workflow.Retry(workflow.RetryPolicy{Attempts: 1}))
})

func sealing(t *testing.T) workflow.Codec {
	t.Helper()
	c, err := codec.Encrypted(codec.JSON(), codec.Keys{
		Seal: []codec.Key{{ID: "s", Secret: bytes.Repeat([]byte{1}, 32)}},
		Hash: []codec.Key{{ID: "h", Secret: bytes.Repeat([]byte{2}, 32)}},
	})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// job is a plain job: it fails with no saved call, so only its body tried.
var job = workflow.Define("mailer", func(ctx workflow.Ctx, in card) (string, error) {
	return "", errors.New("smtp down")
})

// spoofKey returns a call error it built itself, with the card in its key.
var spoofKey = workflow.Define("spoofKey", func(ctx workflow.Ctx, in card) (string, error) {
	return "", &workflow.CallError{Call: "card " + in.Number + "#0", Message: "declined"}
})

// pocketing returns a call error it built itself, with the card in its code.
var pocketing = workflow.Define("pocketing", func(ctx workflow.Ctx, in card) (string, error) {
	return "", &workflow.CallError{Call: "charge#0", Message: "declined", Code: "pay/" + in.Number}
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
		{fl: spoofKey, codes: codes, kind: sentry.TypeError},                                          // a call error the flow built, the card in its key: the flow's own error
		{fl: pocketing, codes: codes, kind: sentry.TypeError},                                         // a call error the flow built, the card in its code: the flow's own error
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
// call's key, the code, the status, the exception and the fingerprint. A
// key or a code a flow built from its input is never sent.
func TestBothFormsInline(t *testing.T) {
	for _, c := range bothCases() {
		live, rebuilt := bothInline(t, c)
		sameEvents(t, c, live, rebuilt)
	}
}

// keeping wraps obs and keeps the last error the host hands over for a run
// of flow that failed, so a
// test knows which form it got: live (a *workflow.CallError in it for a
// failed call) or rebuilt from the journal, which carries no call key yet.
func keeping(obs workflow.Observer, flow string) (workflow.Observer, func() error) {
	var mu sync.Mutex
	var kept error
	return func(o workflow.Observed) {
			if o.Status == workflow.StatusFailed && o.Flow == flow {
				mu.Lock()
				kept = o.Err
				mu.Unlock()
			}
			obs(o)
		}, func() error {
			mu.Lock()
			defer mu.Unlock()
			return kept
		}
}

// spoofing returns an error of its own whose text looks like a failed call's.
var spoofing = workflow.Define("spoofing", func(ctx workflow.Ctx, in card) (string, error) {
	return "", errors.New("invoice#4411: overdue for " + in.Number)
})

// wrappingCall wraps its failed call's error in its own text.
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

var wrappingCall = workflow.Define("wrappingCall", func(ctx workflow.Ctx, in card) (string, error) {
	_, err := workflow.Do(ctx, "charge", codedAction{}, in, workflow.Retry(workflow.RetryPolicy{Attempts: 1}))
	return "", fmt.Errorf("charging: %w", err)
})

func lastException(e *sentrygo.Event) sentrygo.Exception { return e.Exception[len(e.Exception)-1] }

// hostile is an app error whose Error panics, or whose Unwrap returns
// itself.
type hostile struct{ loop bool }

func (h *hostile) Error() string {
	if !h.loop {
		panic("Error panicked")
	}
	return "hostile"
}
func (h *hostile) Unwrap() error {
	if h.loop {
		return h
	}
	return nil
}

// TestHostileError: with WithErrorText the error is sent as the host hands
// it over, so one whose Error panics or whose chain never ends neither
// panics nor hangs the reporter: the first is dropped and logged, the second
// goes out as far as sentry-go reads it, and the next failure still goes out.
func TestHostileError(t *testing.T) {
	for _, h := range []*hostile{{loop: false}, {loop: true}} {
		rep, tr := started(t, sentry.WithErrorText())
		done := make(chan struct{})
		go func() {
			defer close(done)
			rep.Observer()(workflow.Observed{Run: "r", Flow: "f", Status: workflow.StatusFailed, Err: fmt.Errorf("x: %w", h)})
			rep.Observer()(workflow.Observed{Run: "s", Flow: "f", Status: workflow.StatusFailed, Err: errors.New("plain")})
		}()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatalf("loop %v: the observer hangs", h.loop)
		}
		ev := byRun(flushed(t, rep, tr))
		if ev["s"] == nil || (ev["r"] == nil) == h.loop {
			t.Errorf("loop %v: events %v", h.loop, ev)
		}
	}
}

// TestLabelKeys: WithLabels refuses a key Sentry would drop as a tag key;
// WithAllLabels sends such a label in the workflow context instead.
func TestLabelKeys(t *testing.T) {
	hub := newHub(t, &transport{})
	for _, k := range []string{"team/name", "a-key-of-18-chars-", "with space"} {
		if _, err := sentry.New(hub, sentry.WithLabels(fixedLabels{}, k)); !errors.Is(err, sentry.ErrLabelKey) {
			t.Errorf("key %q: %v, want ErrLabelKey", k, err)
		}
	}
	if _, err := sentry.New(hub, sentry.WithLabels(fixedLabels{}, "a-key-of-17-chars")); err != nil {
		t.Errorf("a 17-character key: %v", err)
	}
	rep, tr := started(t, sentry.WithAllLabels(fixedLabels{"tenant": "t1", "team/name": "core"}))
	rep.Observer()(failedRun("r"))
	e := flushed(t, rep, tr)[0]
	if e.Tags[sentry.TagLabelPrefix+"tenant"] != "t1" || e.Tags[sentry.TagLabelPrefix+"team/name"] != "" {
		t.Errorf("tags %v", e.Tags)
	}
	if l, _ := e.Contexts[sentry.ContextName]["labels"].(map[string]string); l["team/name"] != "core" || l["tenant"] != "" {
		t.Errorf("context labels %v", e.Contexts[sentry.ContextName]["labels"])
	}
}

// fixedLabels is a LabelSource that answers these labels for every run.
type fixedLabels map[string]string

func (f fixedLabels) Info(context.Context, workflow.RunRef) (workflow.RunInfo, error) {
	return workflow.RunInfo{Labels: f}, nil
}

// TestCallKeyShape: a key that is not in the core's form, as a CallError
// the flow built itself may hold, is neither tagged nor sent, and the run
// reads as ended by the flow's own error.
func TestCallKeyShape(t *testing.T) {
	rep, tr := started(t)
	rep.Observer()(workflow.Observed{Run: "r", Flow: "f", Status: workflow.StatusFailed, Err: errors.New("x"), Call: "card " + secret + "#0"})
	rep.Observer()(workflow.Observed{Run: "s", Flow: "f", Status: workflow.StatusFailed, Err: errors.New("x"), Call: "pay#2"})
	ev := byRun(flushed(t, rep, tr))
	b, _ := json.Marshal(ev["r"])
	if strings.Contains(string(b), secret) || ev["r"].Tags[sentry.TagCall] != "" || lastException(ev["r"]).Type != sentry.TypeError {
		t.Errorf("a Call of any text was taken as a key: %s", b)
	}
	if x := lastException(ev["s"]); ev["s"].Tags[sentry.TagCall] != "pay" || !strings.HasPrefix(x.Value, "pay#2: ") || x.Type != sentry.TypeCall {
		t.Errorf("a well-formed key was refused: %v %+v", ev["s"].Tags, x)
	}
}

// TestKeysInsideText: with WithErrorText, call keys inside the flow's own
// wrapping are taken out before hashing, so call order never splits an issue.
func TestKeysInsideText(t *testing.T) {
	rep, tr := started(t, sentry.WithErrorText())
	for run, text := range map[string]string{"a": "ctx: pay#0: declined", "b": "ctx: pay#3: charge#1: declined", "c": "ctx: other"} {
		rep.Observer()(workflow.Observed{Run: workflow.RunID(run), Flow: "f", Status: workflow.StatusFailed, Err: errors.New(text)})
	}
	ev := byRun(flushed(t, rep, tr))
	fp := func(run string) string { return strings.Join(ev[run].Fingerprint, ",") }
	if fp("a") != fp("b") || fp("a") == fp("c") {
		t.Errorf("fingerprints %s / %s / %s", fp("a"), fp("b"), fp("c"))
	}
}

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
