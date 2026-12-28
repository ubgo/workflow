package sentry_test

// The tests that run on the engine and the memory backend.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	sentrygo "github.com/getsentry/sentry-go"
	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/codec"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/sentry"
)

// onEngine runs fl with in on the memory engine under opts, with obs as its
// observer, and returns the run's error from Result.
func onEngine(t *testing.T, fl workflow.Flow[card, string], in card, obs workflow.Observer, opts ...engine.Option) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	eng := engine.New(memory.New(), append([]engine.Option{engine.Poll(10 * time.Millisecond), engine.Observe(obs)}, opts...)...)
	w := eng.Worker()
	for _, f := range []workflow.Definition{fl, refusing} {
		if err := w.Register(f); err != nil {
			t.Fatal(err)
		}
	}
	errc := make(chan error, 1)
	go func() { errc <- w.Start(ctx) }()
	h, err := fl.Start(ctx, eng, in)
	if err != nil {
		t.Fatal(err)
	}
	_, runErr := h.Result(ctx)
	if runErr == nil {
		t.Fatal("the flow did not fail")
	}
	if err := w.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-errc; err != nil {
		t.Fatal(err)
	}
	return runErr
}

// TestChildTextWithheld: a child's own error or panic text, saved as it is
// under a sealing codec, never reaches Sentry on the parent's event; the event
// names the call's key and type. WithErrorText sends it.
func TestChildTextWithheld(t *testing.T) {
	for _, number := range []string{secret, "4111-1111-1111-1111" + "1"} {
		rep, tr := started(t)
		onEngine(t, paying, card{Number: number}, rep.Observer(), engine.Codec(sealing(t)))
		var parent *sentrygo.Event
		for _, e := range flushed(t, rep, tr) {
			b, _ := json.Marshal(e)
			if strings.Contains(string(b), number) {
				t.Errorf("%s event carries the card number: %s", e.Tags[sentry.TagFlow], b)
			}
			if e.Tags[sentry.TagFlow] == "paying" {
				parent = e
			}
		}
		if parent == nil {
			t.Fatal("no event for the parent")
		}
		if parent.Tags[sentry.TagCall] != "pay" || !strings.HasPrefix(lastException(parent).Value, "pay#0: ") {
			t.Errorf("parent exception %+v call %q, want pay", lastException(parent), parent.Tags[sentry.TagCall])
		}
	}
	rep, tr := started(t, sentry.WithErrorText())
	onEngine(t, paying, card{Number: "5500"}, rep.Observer())
	for _, e := range flushed(t, rep, tr) {
		if e.Tags[sentry.TagFlow] == "paying" && !strings.Contains(e.Exception[len(e.Exception)-1].Value, "card 5500 refused") {
			t.Errorf("WithErrorText: exception %+v, want the child's text", e.Exception)
		}
	}
}

// bothForms runs fl on the engine and returns the run's event made from what
// the engine hands its Observer and the one made from the RunError Result
// returns, rebuilt from the journal, and the error the engine handed over.
func bothForms(t *testing.T, fl workflow.Flow[card, string], codes *workflow.ErrorCodes, opts ...sentry.Option) (live, rebuilt *sentrygo.Event, handed error) {
	t.Helper()
	rep, tr := started(t, opts...)
	obs, kept := keeping(rep.Observer(), fl.Name())
	runErr := onEngine(t, fl, card{Number: secret}, obs, engine.Errors(codes))
	handed = kept()
	for _, e := range flushed(t, rep, tr) {
		if e.Tags[sentry.TagFlow] == fl.Name() && e.Tags[sentry.TagWhat] == "run" {
			live = e
		}
	}
	var re *workflow.RunError
	if live == nil || !errors.As(runErr, &re) {
		t.Fatalf("%s: live event %v, Result %T", fl.Name(), live, runErr)
	}
	return live, rebuiltEvent(t, fl.Name(), re, opts...), handed
}

// TestBothForms: one fault makes the same event whether it comes from what
// the engine hands its Observer or from the RunError Result rebuilds from
// the journal: the call's key, the code, the status, the exception and the
// fingerprint. The cases are bothCases, run inline by TestBothFormsInline.
func TestBothForms(t *testing.T) {
	for _, c := range bothCases() {
		live, rebuilt, _ := bothForms(t, c.fl, c.codes, c.opts...)
		sameEvents(t, c, live, rebuilt)
	}
}

// TestBothFormsText: with WithErrorText and no code, the fingerprint hashes
// the whole message without its call keys, so the live and the rebuilt form
// of one failure, call keys wrapped inside the flow's own text included, are
// one issue.
func TestBothFormsText(t *testing.T) {
	codes := workflow.NewErrorCodes()
	for _, fl := range []workflow.Flow[card, string]{job, wrappedPlain} {
		live, rebuilt, _ := bothForms(t, fl, codes, sentry.WithErrorText())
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

// pan is a card number whose decoder quotes it when it refuses it, as many
// hand-written decoders do.
type pan string

func (p *pan) UnmarshalJSON(b []byte) error { return fmt.Errorf("not a card number: %s", b) }

// issuing returns the card number as a pan, whose decoder refuses it and
// quotes it.
var issuing = workflow.Define("issuing", func(ctx workflow.Ctx, in card) (pan, error) { return pan(in.Number), nil })

// carding reads issuing's result inside a Run: the read fails to decode, so
// the Run's try fails with the library's decode error, which quotes the
// number. eng is the engine it starts issuing on.
func carding(eng *engine.Engine) workflow.Flow[card, string] {
	return workflow.Define("carding", func(ctx workflow.Ctx, in card) (string, error) {
		return workflow.Run(ctx, "fetch", func(c context.Context) (string, error) {
			h, err := issuing.Start(c, eng, in)
			if err != nil {
				return "", err
			}
			p, err := h.Result(c)
			return string(p), err
		}, workflow.Retry(workflow.RetryPolicy{Attempts: 1}))
	})
}

// TestSealedCodecHidesInput: with a sealing codec, a try that fails with a
// decode error quoting the card number is sent, and the number never reaches
// Sentry: the try's event sends the saved form, which leaves the decode text
// out, and the run's event sends no error text.
func TestSealedCodecHidesInput(t *testing.T) {
	c, err := codec.Encrypted(codec.JSON(), codec.Keys{
		Seal: []codec.Key{{ID: "s", Secret: bytes.Repeat([]byte{1}, 32)}},
		Hash: []codec.Key{{ID: "h", Secret: bytes.Repeat([]byte{2}, 32)}},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	var rep *sentry.Reporter
	eng := engine.New(memory.New(), engine.Poll(10*time.Millisecond), engine.Codec(c), engine.Observe(func(o workflow.Observed) { rep.Observer()(o) }))
	rep, tr := started(t, sentry.WithTries(), sentry.WithErrorText())
	fl := carding(eng)
	w := eng.Worker()
	if err := w.Register(fl, issuing); err != nil {
		t.Fatal(err)
	}
	errc := make(chan error, 1)
	go func() { errc <- w.Start(ctx) }()
	h, err := fl.Start(ctx, eng, card{Number: secret})
	if err != nil {
		t.Fatal(err)
	}
	_, runErr := h.Result(ctx)
	if runErr == nil {
		t.Fatal("the flow did not fail")
	}
	if err := w.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-errc; err != nil {
		t.Fatal(err)
	}
	ev := flushed(t, rep, tr)
	tries := 0
	for _, e := range ev {
		if e.Tags[sentry.TagWhat] == "try" {
			tries++
			if v := lastException(e).Value; !strings.Contains(v, "does not fit the type") {
				t.Errorf("the try event lost its saved decode error: %q", v)
			}
		}
	}
	if tries != 1 || len(ev) != 2 {
		t.Fatalf("events %d with %d try events, want a try event and a run event", len(ev), tries)
	}
	for _, e := range ev {
		b, err := json.Marshal(e)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(b), strings.ReplaceAll(secret, "-", "")[:8]) || strings.Contains(string(b), secret) {
			t.Errorf("%s event carries the card number: %s", e.Tags[sentry.TagWhat], b)
		}
		if len(e.Exception) == 0 || e.Exception[len(e.Exception)-1].Value == "" {
			t.Errorf("%s event without its error", e.Tags[sentry.TagWhat])
		}
	}
}
