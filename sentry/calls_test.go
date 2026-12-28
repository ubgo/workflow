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

// wantCall is the call tag an event should carry for err: the call's id when
// err holds a *workflow.CallError, none otherwise.
func wantCall(err error, call string) string {
	var ce *workflow.CallError
	if errors.As(err, &ce) {
		return call
	}
	return ""
}

// TestChildTextWithheld: a child's own error or panic text, saved as it is
// under a sealing codec, never reaches Sentry on the parent's event; the event
// names the call's key and type. WithErrorText sends it.
func TestChildTextWithheld(t *testing.T) {
	for _, number := range []string{secret, "4111-1111-1111-1111" + "1"} {
		rep, tr := started(t)
		obs, kept := keeping(rep.Observer(), paying.Name())
		onEngine(t, paying, card{Number: number}, obs, engine.Codec(sealing(t)))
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
		if call := wantCall(kept(), "pay"); parent.Tags[sentry.TagCall] != call || call != "" && !strings.HasPrefix(lastException(parent).Value, "pay#0: ") {
			t.Errorf("parent exception %+v call %q, want %q", lastException(parent), parent.Tags[sentry.TagCall], call)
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

// bothForms runs fl on the engine and returns the run's event made from the
// live error the engine hands over today and the one made from the error
// rebuilt from the journal, the form Result returns, and the error the
// engine handed over.
func bothForms(t *testing.T, fl workflow.Flow[card, string], codes *workflow.ErrorCodes, opts ...sentry.Option) (live, rebuilt *sentrygo.Event, handed error) {
	t.Helper()
	opts = append(opts, sentry.WithErrors(codes))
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
	rep2, tr2 := started(t, opts...)
	rep2.Observer()(workflow.Observed{Run: "r", Flow: fl.Name(), Version: 1, Status: workflow.StatusFailed, Err: re.Err})
	return live, flushed(t, rep2, tr2)[0], handed
}

func lastException(e *sentrygo.Event) sentrygo.Exception { return e.Exception[len(e.Exception)-1] }

// TestBothForms: one fault makes the same event whether the engine hands the
// run's error over live or rebuilt from the journal, wherever both carry the
// same facts: the code, the status and the fingerprint always; the call's key
// only on the live form, since the rebuilt one carries none yet.
func TestBothForms(t *testing.T) {
	codes := workflow.NewErrorCodes().MustRegister("cards/stolen", errStolen).MustRegister("cards/lost", errLost)
	for _, c := range []struct {
		fl   workflow.Flow[card, string]
		call string // the live form's call tag; "" for none
		code string
	}{
		{job, "", ""},                                  // a flow's own error
		{panicky, "", ""},                              // a flow's panic
		{spoofing, "", ""},                             // a flow's own error that looks like a call's
		{coded, "charge", "cards/stolen"},              // a coded call error
		{wrappingCall, "charge", "cards/stolen"},       // a wrapped call error
		{wrapping, "charge", ""},                       // a wrapped call error with no code
		{joining, "charge", "cards/lost+cards/stolen"}, // two call errors joined
		{joining32, "charge", "cards/stolen"},          // 32 call errors joined
	} {
		live, rebuilt, handed := bothForms(t, c.fl, codes)
		name := c.fl.Name()
		call := wantCall(handed, c.call) // none once the engine hands over the rebuilt form
		if live.Tags[sentry.TagCall] != call || rebuilt.Tags[sentry.TagCall] != "" {
			t.Errorf("%s: call live %q rebuilt %q, want %q and none", name, live.Tags[sentry.TagCall], rebuilt.Tags[sentry.TagCall], call)
		}
		for _, k := range []string{sentry.TagCode, sentry.TagStatus, sentry.TagFlow} {
			if live.Tags[k] != rebuilt.Tags[k] {
				t.Errorf("%s: tag %s live %q rebuilt %q", name, k, live.Tags[k], rebuilt.Tags[k])
			}
		}
		if live.Tags[sentry.TagCode] != c.code {
			t.Errorf("%s: code %q, want %q", name, live.Tags[sentry.TagCode], c.code)
		}
		if a, b := strings.Join(live.Fingerprint, ","), strings.Join(rebuilt.Fingerprint, ","); a != b {
			t.Errorf("%s: fingerprint live %s rebuilt %s", name, a, b)
		}
		lx, rx := lastException(live), lastException(rebuilt)
		if call == "" && (lx.Type != rx.Type || lx.Value != rx.Value || lx.Type != sentry.TypeError) {
			t.Errorf("%s: exception live %+v rebuilt %+v, want one of kind error", name, lx, rx)
		}
		if call != "" && (lx.Type != sentry.TypeCall || !strings.HasPrefix(lx.Value, call+"#0: ") || rx.Type != sentry.TypeError) {
			t.Errorf("%s: exception live %+v rebuilt %+v", name, lx, rx)
		}
		for _, e := range []*sentrygo.Event{live, rebuilt} {
			b, _ := json.Marshal(e)
			if strings.Contains(string(b), secret) || strings.Contains(string(b), "invoice") || strings.Contains(string(b), "smtp") {
				t.Errorf("%s: the event carries error text: %s", name, b)
			}
		}
	}
}

// hostile is an app error whose Is panics, or whose Unwrap returns itself.
type hostile struct{ loop bool }

func (h *hostile) Error() string { return "hostile " + secret }
func (h *hostile) Is(error) bool {
	if !h.loop {
		panic("Is panicked")
	}
	return false
}
func (h *hostile) Unwrap() error {
	if h.loop {
		return h
	}
	return nil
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

// TestHostileError: an error whose Is panics or whose chain never ends
// neither panics nor hangs the observer, and its event goes out without
// its text, even with WithErrorText.
func TestHostileError(t *testing.T) {
	for _, h := range []*hostile{{loop: false}, {loop: true}} {
		rep, tr := started(t, sentry.WithErrorText())
		done := make(chan struct{})
		go func() {
			defer close(done)
			rep.Observer()(workflow.Observed{Run: "r", Flow: "f", Status: workflow.StatusFailed, Err: fmt.Errorf("x: %w", h)})
		}()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatalf("loop %v: the observer hangs", h.loop)
		}
		e := flushed(t, rep, tr)[0]
		if v := lastException(e).Value; strings.Contains(v, secret) {
			t.Errorf("loop %v: exception %q", h.loop, v)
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

// keyed is a rebuilt error that names its failed call, as the core may offer.
type keyed struct{}

func (keyed) Error() string   { return "pay#3: card " + secret + " refused" }
func (keyed) CallKey() string { return "pay#3" }

// deepKeyed names a call and wraps itself, or a fresh error of its kind on
// every Unwrap.
type deepKeyed struct {
	fresh bool
	depth int
}

func (d *deepKeyed) Error() string   { return "deep" }
func (d *deepKeyed) CallKey() string { return "pay#0" }
func (d *deepKeyed) Unwrap() error {
	if d.fresh {
		return &deepKeyed{fresh: true, depth: d.depth + 1}
	}
	return d
}

// TestKeyedEndlessChain: an error that names its call and whose chain never
// ends is read no further than the limit: the observer returns at once, with
// no key, no code and no text, even with WithErrorText.
func TestKeyedEndlessChain(t *testing.T) {
	for _, fresh := range []bool{false, true} {
		rep, tr := started(t, sentry.WithErrorText(), sentry.WithErrors(workflow.NewErrorCodes()))
		done := make(chan struct{})
		go func() {
			defer close(done)
			rep.Observer()(workflow.Observed{Run: "r", Flow: "f", Status: workflow.StatusFailed, Err: &deepKeyed{fresh: fresh}})
		}()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Fatalf("fresh %v: the observer hangs", fresh)
		}
		e := flushed(t, rep, tr)[0]
		if x := lastException(e); e.Tags[sentry.TagCall] != "" || x.Value == "deep" || x.Type != sentry.TypeError {
			t.Errorf("fresh %v: call %q exception %+v", fresh, e.Tags[sentry.TagCall], x)
		}
	}
}

// TestCallKeyShape: a CallError the flow builds itself with a Call that is
// not a call key names no call.
func TestCallKeyShape(t *testing.T) {
	rep, tr := started(t)
	rep.Observer()(workflow.Observed{Run: "r", Flow: "f", Status: workflow.StatusFailed, Err: &workflow.CallError{Call: "card " + secret + "#0", Message: "x"}})
	rep.Observer()(workflow.Observed{Run: "s", Flow: "f", Status: workflow.StatusFailed, Err: &workflow.CallError{Call: "pay#2", Message: "x"}})
	ev := byRun(flushed(t, rep, tr))
	b, _ := json.Marshal(ev["r"])
	if strings.Contains(string(b), secret) || ev["r"].Tags[sentry.TagCall] != "" || lastException(ev["r"]).Type != sentry.TypeError {
		t.Errorf("a Call of any text was taken as a key: %s", b)
	}
	if ev["s"].Tags[sentry.TagCall] != "pay" {
		t.Errorf("a well-formed key was refused: %v", ev["s"].Tags)
	}
}

// TestCallKeyer: a rebuilt error with a CallKey method gets its call's key,
// never its text.
func TestCallKeyer(t *testing.T) {
	rep, tr := started(t)
	rep.Observer()(workflow.Observed{Run: "r", Flow: "f", Status: workflow.StatusFailed, Err: keyed{}})
	e := flushed(t, rep, tr)[0]
	if x := lastException(e); e.Tags[sentry.TagCall] != "pay" || x.Type != sentry.TypeCall || !strings.HasPrefix(x.Value, "pay#3: ") || strings.Contains(x.Value, secret) {
		t.Errorf("call %q exception %+v", e.Tags[sentry.TagCall], x)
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

// savedCoded is a rebuilt error that holds the codes it was saved under, as
// the core may offer.
type savedCoded struct{ code string }

func (s savedCoded) Error() string     { return "x" }
func (s savedCoded) SavedCode() string { return s.code }

// TestSavedCodes: a failed call's code is sent as it was saved, even for an
// error type whose JSON does not decode back, which a table lookup would
// lose. A rebuilt error gets it through SavedCode; without it (today's core)
// the rebuilt form loses it.
func TestSavedCodes(t *testing.T) {
	codes := workflow.NewErrorCodes()
	if err := workflow.RegisterErrorType[*wrapErr](codes, "cards/wrap"); err != nil {
		t.Fatal(err)
	}
	live, rebuilt, handed := bothForms(t, wrapped, codes)
	if wantCall(handed, "charge") != "" && live.Tags[sentry.TagCode] != "cards/wrap" {
		t.Errorf("live code %q, want the saved cards/wrap", live.Tags[sentry.TagCode])
	}
	if rebuilt.Tags[sentry.TagCode] != live.Tags[sentry.TagCode] {
		t.Logf("known gap until the core offers SavedCode: rebuilt code %q, live %q", rebuilt.Tags[sentry.TagCode], live.Tags[sentry.TagCode])
	}
	rep, tr := started(t, sentry.WithErrors(codes))
	rep.Observer()(workflow.Observed{Run: "r", Flow: "f", Status: workflow.StatusFailed, Err: savedCoded{code: "cards/wrap+permanent"}})
	if got := flushed(t, rep, tr)[0].Tags[sentry.TagCode]; got != "cards/wrap+permanent" {
		t.Errorf("SavedCode: code %q", got)
	}
}

// stateful answers Unwrap with nothing the first time and with an endless
// chain of fresh errors after, as an Unwrap with state might.
type stateful struct{ asked bool }

func (s *stateful) Error() string { return "stateful" }
func (s *stateful) Unwrap() error {
	if !s.asked {
		s.asked = true
		return nil
	}
	return &stateful{asked: true}
}

// TestStatefulUnwrap: the codes are read over the chain as it was first read,
// so an Unwrap that answers differently later cannot hang the observer.
func TestStatefulUnwrap(t *testing.T) {
	rep, tr := started(t, sentry.WithErrors(workflow.NewErrorCodes()))
	done := make(chan struct{})
	go func() {
		defer close(done)
		rep.Observer()(workflow.Observed{Run: "r", Flow: "f", Status: workflow.StatusFailed, Err: &stateful{}})
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("the observer hangs")
	}
	flushed(t, rep, tr)
}

// TestSharedAndNilCount: an error shared by many branches is read once (nils
// are not counted either; TestBothForms joins 32 call errors), so a wide
// chain of few distinct errors is read whole and keeps its codes.
func TestSharedAndNilCount(t *testing.T) {
	shared := workflow.Permanent(errors.New("p"))
	var errs []error
	for range 100 {
		errs = append(errs, shared, nil)
	}
	rep, tr := started(t)
	rep.Observer()(workflow.Observed{Run: "r", Flow: "f", Status: workflow.StatusFailed, Err: errors.Join(errs...)})
	if got := flushed(t, rep, tr)[0].Tags[sentry.TagCode]; got != "permanent" {
		t.Errorf("code %q, want permanent", got)
	}
}
