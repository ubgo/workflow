package sentry_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync/atomic"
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

// pan is a card number whose decoder quotes it when it refuses it, as many
// hand-written decoders do.
type pan string

func (p *pan) UnmarshalJSON(b []byte) error { return fmt.Errorf("not a card number: %s", b) }

// checker is an action whose input cannot be decoded again for its try.
type checker struct{}

func (checker) Name() string                             { return "card.check" }
func (checker) Run(context.Context, pan) (string, error) { return "ok", nil }

// carding hands its card number to an action, whose input fails to decode
// and quotes the number.
var carding = workflow.Define("carding", func(ctx workflow.Ctx, in card) (string, error) {
	return workflow.Do(ctx, "check", checker{}, pan(in.Number), workflow.Retry(workflow.RetryPolicy{Attempts: 1}))
})

// TestSealedCodecHidesInput: with a sealing codec, a decode error that quotes
// the card number never reaches Sentry: the run's event sends no error text,
// and the try's sends the saved form, which leaves the decode text out.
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
	rep, tr := started(t, sentry.WithTries())
	w := eng.Worker()
	if err := w.Register(carding); err != nil {
		t.Fatal(err)
	}
	errc := make(chan error, 1)
	go func() { errc <- w.Start(ctx) }()
	h, err := carding.Start(ctx, eng, card{Number: secret})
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
	if len(ev) == 0 {
		t.Fatal("nothing sent")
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
	if len(x) != 1 || x[0].Type != "*errors.errorString" || !strings.Contains(x[0].Value, "*errors.errorString") {
		t.Errorf("exception %+v, want the innermost type only", x)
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

// charger declines its try when At reaches Of.
type charger struct{}

type turn struct{ At, Of int }

func (charger) Name() string { return "card.charge" }
func (charger) Run(_ context.Context, t turn) (string, error) {
	if t.At == t.Of {
		return "", errDeclined
	}
	return "ok", nil
}

// failing fails its n-th call of charge, so the failed call's key, and the
// prefix of the saved message, depend on the input.
var failing = workflow.Define("failing", func(ctx workflow.Ctx, n int) (string, error) {
	for i := 1; i <= n; i++ {
		if _, err := workflow.Do(ctx, "charge", charger{}, turn{At: i, Of: n}, workflow.Retry(workflow.RetryPolicy{Attempts: 1})); err != nil {
			return "", err
		}
	}
	return "done", nil
})

// parent calls failing after n-1 calls that succeed, so its failed call's
// key depends on the input too.
var parent = workflow.Define("parent", func(ctx workflow.Ctx, n int) (string, error) {
	for i := 1; i < n; i++ {
		if _, err := workflow.Call(ctx, "pay", failing, 0); err != nil {
			return "", err
		}
	}
	return workflow.Call(ctx, "pay", failing, n)
})

// TestCallKeysOutOfFingerprint: two runs of one parent failing the same way
// through Call, at different call orders, are one issue, also when the
// fingerprint hashes the text (WithErrorText).
func TestCallKeysOutOfFingerprint(t *testing.T) {
	rep, tr := started(t, sentry.WithErrorText())
	for _, n := range []int{1, 3} {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		_, err := workflow.RunInline(ctx, parent, n, workflow.Observe(rep.Observer()))
		cancel()
		if err == nil {
			t.Fatal("the flow did not fail")
		}
	}
	var runs []string
	for _, e := range flushed(t, rep, tr) {
		if e.Tags[sentry.TagFlow] == "parent" {
			runs = append(runs, strings.Join(e.Fingerprint, ",")+" ("+e.Exception[len(e.Exception)-1].Value+")")
		}
	}
	if len(runs) != 2 {
		t.Fatalf("parent events: %v", runs)
	}
	a, x, _ := strings.Cut(runs[0], " (")
	b, y, _ := strings.Cut(runs[1], " (")
	if x == y || !strings.Contains(x, "declined") {
		t.Fatalf("the two failures do not differ in their call keys: %s / %s", x, y)
	}
	if a != b {
		t.Errorf("one failure, two fingerprints:\n%s\n%s", runs[0], runs[1])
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

// TestCodelessRunTry: a Run's try has no action, so with no code it is grouped
// by its saved message, without call keys.
func TestCodelessRunTry(t *testing.T) {
	rep, tr := started(t, sentry.WithTries())
	try := func(run, msg string) {
		rep.Observer()(workflow.Observed{Run: workflow.RunID(run), Flow: "f", Record: journal.Record{ID: "x", Kind: journal.KindRun,
			Status: journal.StatusRetry, Tries: 1, Err: &journal.SavedError{Msg: msg}}})
	}
	try("a", "timeout")
	try("b", "disk full")
	try("c", "inner#4: timeout")
	ev := byRun(flushed(t, rep, tr))
	fp := func(run string) string { return strings.Join(ev[run].Fingerprint, ",") }
	if fp("a") == fp("b") {
		t.Errorf("two failures merged: %s", fp("a"))
	}
	if fp("a") != fp("c") {
		t.Errorf("call keys split one failure: %s / %s", fp("a"), fp("c"))
	}
}

// wrapping wraps its failed call's error with the input, as a careless flow
// might.
var wrapping = workflow.Define("wrapping", func(ctx workflow.Ctx, in card) (string, error) {
	_, err := workflow.Run(ctx, "charge", func(context.Context) (string, error) { return "", errDeclined },
		workflow.Retry(workflow.RetryPolicy{Attempts: 1}))
	return "", fmt.Errorf("charging %s: %w", in.Number, err)
})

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

// TestGoexitInSend: a WithEvent that leaves its goroutine by runtime.Goexit
// still marks its failure handed on, so a later Flush does not wait for it.
func TestGoexitInSend(t *testing.T) {
	tr := &transport{}
	var calls atomic.Int32
	rep, err := sentry.New(newHub(t, tr), sentry.WithEvent(func(e *sentrygo.Event, f sentry.Failure) *sentrygo.Event {
		if calls.Add(1) == 1 {
			runtime.Goexit()
		}
		return e
	}))
	if err != nil {
		t.Fatal(err)
	}
	rep.Observer()(failedRun("a"))
	gone := make(chan struct{})
	go func() {
		defer close(gone)
		rep.Flush(context.Background()) // sends a itself and leaves by Goexit
	}()
	<-gone
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if !rep.Flush(ctx) {
		t.Fatal("Flush waited for a failure whose send left by Goexit")
	}
}
