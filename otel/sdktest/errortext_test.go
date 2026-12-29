package sdktest

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/memory"
	wfotel "github.com/ubgo/workflow/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

// planted is what an app's error may quote; no other text here holds it.
const planted = "4242-planted"

// everything is all a span holds that a backend shows, as text.
func everything(s sdktrace.ReadOnlySpan) string {
	var b strings.Builder
	fmt.Fprintf(&b, "name=%s status=%s", s.Name(), s.Status().Description)
	for _, kv := range s.Attributes() {
		fmt.Fprintf(&b, " %s=%s", kv.Key, kv.Value.Emit())
	}
	for _, e := range s.Events() {
		fmt.Fprintf(&b, " event:%s", e.Name)
		for _, kv := range e.Attributes {
			fmt.Fprintf(&b, " %s=%s", kv.Key, kv.Value.Emit())
		}
	}
	for _, l := range s.Links() {
		for _, kv := range l.Attributes {
			fmt.Fprintf(&b, " link:%s=%s", kv.Key, kv.Value.Emit())
		}
	}
	return b.String()
}

// The text of an error is nowhere on a span or a metric unless the app asks
// for it (WithErrorText): not in a status, an event, an attribute or a name,
// whoever failed and however, under RunInline and on the engine. What failed
// is still told: the status, the codes and the call.
func TestErrorTextIsOptIn(t *testing.T) {
	once := workflow.Retry(workflow.RetryPolicy{Attempts: 1})
	fails := map[string]struct {
		body  func(ctx workflow.Ctx, in item) (item, error)
		quiet bool // no call of its own fails: only the run's span tells
	}{
		"an action": {body: func(ctx workflow.Ctx, in item) (item, error) {
			return workflow.Do(ctx, "charge", act{"charge", tries(errors.New("card " + planted))}, in, once)
		}},
		"a permanent one": {body: func(ctx workflow.Ctx, in item) (item, error) {
			return workflow.Do(ctx, "charge", act{"charge", tries(workflow.Permanent(errors.New("card " + planted)))}, in, once)
		}},
		"an action that panics": {body: func(ctx workflow.Ctx, in item) (item, error) {
			return workflow.Do(ctx, "charge", act{"charge", func(context.Context, item) (item, error) { panic("card " + planted) }}, in, once)
		}},
		"a run call": {body: func(ctx workflow.Ctx, in item) (item, error) {
			return workflow.Run(ctx, "work", func(context.Context) (item, error) { return in, fmt.Errorf("card %s", planted) }, once)
		}},
		"the body":         {quiet: true, body: func(_ workflow.Ctx, in item) (item, error) { return in, errors.New("card " + planted) }},
		"the body's panic": {quiet: true, body: func(workflow.Ctx, item) (item, error) { panic("card " + planted) }},
		"a child": {body: func(ctx workflow.Ctx, in item) (item, error) {
			return workflow.Call(ctx, "kid", textChild, in)
		}},
	}
	for _, host := range []string{"inline", "engine"} {
		for _, asked := range []bool{false, true} {
			for name, c := range fails {
				t.Run(fmt.Sprintf("%s/asked %v/%s", host, asked, name), func(t *testing.T) {
					var opts []wfotel.Option
					if asked {
						opts = append(opts, wfotel.WithErrorText())
					}
					r := newRig(t, opts...)
					fl := workflow.Define("otel-text", c.body, once)
					if err := failOn(t, r, host, fl); err == nil || !strings.Contains(err.Error(), planted) {
						t.Fatalf("the run did not fail with the planted text: %v", err)
					}
					failed, withText := 0, 0
					for _, s := range r.spans.Ended() {
						if s.Status().Code == codes.Error {
							failed++
						}
						if strings.Contains(everything(s), planted) {
							withText++
						}
						if !asked && (s.Status().Description != "" || strings.Contains(everything(s), "exception")) {
							t.Errorf("%s holds an error's text: %s", s.Name(), everything(s))
						}
					}
					if want := map[bool]int{true: 1, false: 2}[c.quiet]; failed < want {
						t.Errorf("%d failed spans, want at least %d", failed, want)
					}
					if asked != (withText > 0) {
						t.Errorf("the text is on %d spans, asked for: %v", withText, asked)
					}
					var rm metricdata.ResourceMetrics
					if err := r.reader.Collect(context.Background(), &rm); err != nil {
						t.Fatal(err)
					}
					if strings.Contains(fmt.Sprintf("%+v", rm), planted) {
						t.Error("the text is in a metric")
					}
				})
			}
		}
	}
}

// textChild fails in a call of its own.
var textChild = workflow.Define("otel-text-child", func(ctx workflow.Ctx, in item) (item, error) {
	return workflow.Run(ctx, "work", func(context.Context) (item, error) { return in, errors.New("card " + planted) },
		workflow.Retry(workflow.RetryPolicy{Attempts: 1}))
}, workflow.Retry(workflow.RetryPolicy{Attempts: 1}))

// failOn runs fl on a host until it failed and returns its error.
func failOn(t *testing.T, r *rig, host string, fl workflow.Flow[item, item]) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if host == "inline" {
		_, err := inline(r, ctx, fl, item{1})
		return err
	}
	eng := engine.New(memory.New(), engine.Poll(5*time.Millisecond), engine.Observe(r.inst.Observer()), engine.Hook(r.inst.Hooks()))
	w := eng.Worker()
	if err := w.Register(fl, textChild); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- w.Start(ctx) }()
	h, err := fl.Start(ctx, eng, item{1})
	if err != nil {
		t.Fatal(err)
	}
	_, err = h.Result(ctx)
	if derr := errors.Join(w.Drain(ctx), <-done); derr != nil {
		t.Fatal(derr)
	}
	return err
}
