package sentry_test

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
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/sentry"
)

// TestRunErrorTypeOnly: the text of an error the flow returns itself stays
// out, the event naming its type; WithErrorText sends it.
func TestRunErrorTypeOnly(t *testing.T) {
	failed := func(rep *sentry.Reporter, run, text string) {
		rep.Observer()(workflow.Observed{Run: workflow.RunID(run), Flow: "f", Status: workflow.StatusFailed, Err: fmt.Errorf("charging: %w", errors.New(text))})
	}
	rep, tr := started(t)
	failed(rep, "a", "card "+secret)
	failed(rep, "b", "another text")
	ev := byRun(flushed(t, rep, tr))
	b, _ := json.Marshal(ev["a"])
	if strings.Contains(string(b), secret) || strings.Contains(string(b), "charging") {
		t.Errorf("the event carries the error's text: %s", b)
	}
	x := ev["a"].Exception
	if len(x) != 1 || x[0].Type != sentry.TypeError || strings.Contains(x[0].Value, "errors") {
		t.Errorf("exception %+v, want the kind only", x)
	}
	if a, b := strings.Join(ev["a"].Fingerprint, ","), strings.Join(ev["b"].Fingerprint, ","); a != b {
		t.Errorf("one type, two fingerprints: %s / %s", a, b)
	}

	rep, tr = started(t, sentry.WithErrorText())
	failed(rep, "c", "card declined")
	e := flushed(t, rep, tr)[0]
	if v := e.Exception[len(e.Exception)-1].Value; !strings.Contains(v, "card declined") {
		t.Errorf("WithErrorText: exception %q, want the text", v)
	}
}

// TestRunWithoutError: a run that ends failed with no error is sent with a
// fixed text that leaves its run id out.
func TestRunWithoutError(t *testing.T) {
	rep, tr := started(t)
	rep.Observer()(workflow.Observed{Run: "run-7731", Flow: "f", Status: workflow.StatusFailed})
	e := flushed(t, rep, tr)[0]
	if v := e.Exception[len(e.Exception)-1].Value; v == "" || strings.Contains(v, "7731") {
		t.Errorf("exception %q", v)
	}
}

// TestWithheldNamesStatus: a changed run's withheld error says changed, not
// failed, with and without a call key; a failed one still says failed.
func TestWithheldNamesStatus(t *testing.T) {
	rep, tr := started(t, sentry.WithChanged())
	obs := rep.Observer()
	obs(workflow.Observed{Run: "c", Flow: "f", Status: workflow.StatusChanged, Err: errors.New("x")})
	obs(workflow.Observed{Run: "k", Flow: "f", Status: workflow.StatusChanged, Err: errors.New("x"), Call: "pay#0"})
	obs(workflow.Observed{Run: "f", Flow: "f", Status: workflow.StatusFailed, Err: errors.New("x"), Call: "pay#0"})
	ev := byRun(flushed(t, rep, tr))
	for _, run := range []string{"c", "k"} {
		if v := lastException(ev[run]).Value; !strings.Contains(v, "changed") || strings.Contains(v, "failed") {
			t.Errorf("run %s: %q, want it to say changed", run, v)
		}
	}
	if v := lastException(ev["f"]).Value; !strings.HasPrefix(v, "pay#0: the call failed") {
		t.Errorf("failed run: %q", v)
	}
}

// TestTryTextOptIn: a try's event sends no error text by default, only its
// call's id; WithErrorText sends the saved text.
func TestTryTextOptIn(t *testing.T) {
	try := workflow.Observed{Run: "r", Flow: "f", Record: journal.Record{Key: "charge#0", ID: "charge", Kind: journal.KindDo, Action: "card.charge",
		Status: journal.StatusRetry, Tries: 1, Err: &journal.SavedError{Msg: "card " + secret + " declined"}}}
	for _, text := range []bool{false, true} {
		opts := []sentry.Option{sentry.WithTries()}
		if text {
			opts = append(opts, sentry.WithErrorText())
		}
		rep, tr := started(t, opts...)
		rep.Observer()(try)
		ev := flushed(t, rep, tr)
		if len(ev) != 1 {
			t.Fatalf("events %d", len(ev))
		}
		v := lastException(ev[0]).Value
		if sent := strings.Contains(v, secret); sent != text {
			t.Errorf("WithErrorText %v: the text sent %v: %q", text, sent, v)
		}
		if !text && !strings.HasPrefix(v, "charge: the try failed") {
			t.Errorf("withheld try text %q", v)
		}
	}
}

// TestWrappedCallError: a run that ends with its failed call's error wrapped
// in the flow's own text sends only the call's saved part.
func TestWrappedCallError(t *testing.T) {
	rep, tr := started(t)
	if _, err := workflow.RunInline(context.Background(), wrapping, card{Number: secret}, workflow.Observe(rep.Observer())); err == nil {
		t.Fatal("the flow did not fail")
	}
	e := flushed(t, rep, tr)[0]
	b, _ := json.Marshal(e)
	if strings.Contains(string(b), secret) {
		t.Errorf("the event carries the flow's text: %s", b)
	}
	if x := e.Exception[len(e.Exception)-1]; !strings.HasPrefix(x.Value, "charge#0: ") || x.Type != "*workflow.CallError" || e.Tags[sentry.TagCall] != "charge" {
		t.Errorf("exception %+v call %q, want the call's key and type", x, e.Tags[sentry.TagCall])
	}
}

// TestCallKeyShape: an Observed.Call that is not in the core's form, which no
// host here sends but any caller of the observer can, is neither tagged nor
// sent, and the run reads as ended by the flow's own error.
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

// userKey returns an error of its own that reads as a failed call's, with a
// user's id in a key of the core's form.
var userKey = workflow.Define("userKey", func(ctx workflow.Ctx, in card) (string, error) {
	return "", errors.New("user@tenant42#0: declined")
})

// TestSpoofKeyNoSpace: text the flow wrote in the form of the core's key, with
// a user's id in it, is never sent: a key comes only from a call error the
// core built, never from text, so the run reads as ended by the flow's own
// error.
func TestSpoofKeyNoSpace(t *testing.T) {
	rep, tr := started(t)
	if _, err := workflow.RunInline(context.Background(), userKey, card{Number: secret}, workflow.Observe(rep.Observer())); err == nil {
		t.Fatal("the flow did not fail")
	}
	e := flushed(t, rep, tr)[0]
	b, _ := json.Marshal(e)
	if strings.Contains(string(b), "tenant42") || e.Tags[sentry.TagCall] != "" || lastException(e).Type != sentry.TypeError {
		t.Errorf("the flow's own key is sent: %s", b)
	}
}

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
