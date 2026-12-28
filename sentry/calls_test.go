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
	"github.com/ubgo/workflow/memory"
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
		if x := parent.Exception[len(parent.Exception)-1]; !strings.HasPrefix(x.Value, "pay#0: ") || x.Type != "*workflow.CallError" || parent.Tags[sentry.TagCall] != "pay" {
			t.Errorf("parent exception %+v call %q", x, parent.Tags[sentry.TagCall])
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

// TestRebuiltError: the error the engine rebuilds from the journal, the form
// an Observer gets once the host hands over only that, makes the same event
// as the live error: call, code, type and fingerprint. The rebuilt error is
// the one Result returns.
func TestRebuiltError(t *testing.T) {
	codes := workflow.NewErrorCodes().MustRegister("cards/stolen", errStolen)
	for _, fl := range []workflow.Flow[card, string]{coded, paying} {
		var live *sentrygo.Event
		rep, tr := started(t, sentry.WithErrors(codes))
		runErr := onEngine(t, fl, card{Number: secret}, rep.Observer(), engine.Errors(codes))
		for _, e := range flushed(t, rep, tr) {
			if e.Tags[sentry.TagFlow] == fl.Name() {
				live = e
			}
		}
		if fl.Name() == "coded" && live.Tags[sentry.TagCode] != "cards/stolen" {
			t.Errorf("live code %q, want the registered one", live.Tags[sentry.TagCode])
		}
		var re *workflow.RunError
		if !errors.As(runErr, &re) {
			t.Fatalf("%s: Result %T, want a *workflow.RunError", fl.Name(), runErr)
		}
		rep2, tr2 := started(t, sentry.WithErrors(codes))
		rep2.Observer()(workflow.Observed{Run: "r", Flow: fl.Name(), Version: 1, Status: workflow.StatusFailed, Err: re.Err})
		got := flushed(t, rep2, tr2)[0]
		for _, k := range []string{sentry.TagCall, sentry.TagCode} {
			if got.Tags[k] != live.Tags[k] || live.Tags[k] == "" && k == sentry.TagCall {
				t.Errorf("%s: tag %s rebuilt %q, live %q", fl.Name(), k, got.Tags[k], live.Tags[k])
			}
		}
		gx, lx := got.Exception[len(got.Exception)-1], live.Exception[len(live.Exception)-1]
		if gx.Type != lx.Type || gx.Value != lx.Value {
			t.Errorf("%s: exception rebuilt %+v, live %+v", fl.Name(), gx, lx)
		}
		if a, b := strings.Join(got.Fingerprint, ","), strings.Join(live.Fingerprint, ","); a != b {
			t.Errorf("%s: fingerprint rebuilt %s, live %s", fl.Name(), a, b)
		}
	}
	// A rebuilt error with no call in front: no Go type is known.
	rep, tr := started(t)
	runErr := onEngine(t, job, card{Number: secret}, rep.Observer())
	var re *workflow.RunError
	errors.As(runErr, &re)
	rep2, tr2 := started(t)
	rep2.Observer()(workflow.Observed{Run: "r", Flow: "mailer", Status: workflow.StatusFailed, Err: re.Err})
	x := flushed(t, rep2, tr2)[0].Exception
	if x[len(x)-1].Type != "error" || strings.Contains(x[len(x)-1].Value, "smtp") {
		t.Errorf("rebuilt plain error: %+v", x)
	}
	flushed(t, rep, tr)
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
