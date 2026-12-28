package sdktest

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	wfotel "github.com/ubgo/workflow/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

type item struct{ N int }

// act is an Action from a function.
type act struct {
	name string
	fn   func(context.Context, item) (item, error)
}

func (a act) Name() string                                   { return a.name }
func (a act) Run(ctx context.Context, in item) (item, error) { return a.fn(ctx, in) }

// tries answers each try in turn with the next error; nil after the list.
func tries(errs ...error) func(context.Context, item) (item, error) {
	var n atomic.Int32
	return func(_ context.Context, in item) (item, error) {
		i := int(n.Add(1)) - 1
		if i < len(errs) && errs[i] != nil {
			return item{}, errs[i]
		}
		return item{N: in.N + 1}, nil
	}
}

func doFlow(name string, fn func(context.Context, item) (item, error), opts ...workflow.CallOption) workflow.Flow[item, item] {
	return workflow.Define(name, func(ctx workflow.Ctx, in item) (item, error) {
		return workflow.Do(ctx, "charge", act{"charge", fn}, in, opts...)
	})
}

func str(t *testing.T, s sdktrace.ReadOnlySpan, key string) string {
	t.Helper()
	v, ok := attr(s, key)
	if !ok {
		t.Fatalf("span %q has no %s", s.Name(), key)
	}
	return v.Emit()
}

func TestDoSpanInline(t *testing.T) {
	r := newRig(t)
	if _, err := inline(r, context.Background(), doFlow("otel-do", tries()), item{1}); err != nil {
		t.Fatal(err)
	}
	do, body := r.named("workflow.do charge"), r.named("workflow.body")
	if len(do) != 1 || len(body) != 1 {
		t.Fatalf("spans %d do, %d body", len(do), len(body))
	}
	s := do[0]
	for k, want := range map[string]string{
		wfotel.AttrCallKey: "charge#0", wfotel.AttrCallKind: "do", wfotel.AttrCallAction: "charge",
		wfotel.AttrCallTry: "0", wfotel.AttrCallOutcome: "ok",
	} {
		if got := str(t, s, k); got != want {
			t.Errorf("%s = %q, want %q", k, got, want)
		}
	}
	run := str(t, s, wfotel.AttrRun)
	if !strings.HasPrefix(run, "r_") || str(t, body[0], wfotel.AttrRun) != run {
		t.Errorf("run %q, body's %q", run, str(t, body[0], wfotel.AttrRun))
	}
	if str(t, body[0], wfotel.AttrCallKind) != "body" || str(t, body[0], wfotel.AttrCallKey) != "~body" || str(t, body[0], wfotel.AttrCallOutcome) != "ok" {
		t.Errorf("body span %v", body[0].Attributes())
	}
	if s.Status().Code != codes.Unset {
		t.Errorf("status %v", s.Status())
	}
	if s.Parent().SpanID() != body[0].SpanContext().SpanID() {
		t.Error("the Do's span is not a child of the body's")
	}
	if n := r.count(wfotel.MetricTryDuration, attribute.String(wfotel.AttrCallKind, "do"), attribute.String(wfotel.AttrCallOutcome, "ok"), attribute.String(wfotel.AttrCallAction, "charge")); n != 1 {
		t.Errorf("try duration samples %d", n)
	}
}

func TestRetrySpans(t *testing.T) {
	r := newRig(t)
	fl := doFlow("otel-retry", tries(errors.New("boom")), workflow.Retry(workflow.RetryPolicy{Attempts: 2}))
	if _, err := inline(r, context.Background(), fl, item{1}); err != nil {
		t.Fatal(err)
	}
	do := r.named("workflow.do charge")
	if len(do) != 2 {
		t.Fatalf("%d do spans", len(do))
	}
	failed, ok := do[0], do[1]
	if str(t, failed, wfotel.AttrCallTry) != "0" || str(t, failed, wfotel.AttrCallOutcome) != "error" {
		t.Errorf("first try %v", failed.Attributes())
	}
	if failed.Status().Code != codes.Error || failed.Status().Description != "boom" {
		t.Errorf("first try status %v", failed.Status())
	}
	if len(failed.Events()) != 1 || failed.Events()[0].Name != "exception" {
		t.Errorf("first try events %v", failed.Events())
	}
	if str(t, ok, wfotel.AttrCallTry) != "1" || str(t, ok, wfotel.AttrCallOutcome) != "ok" || ok.Status().Code != codes.Unset {
		t.Errorf("second try %v %v", ok.Attributes(), ok.Status())
	}
	if n := r.count(wfotel.MetricTryDuration, attribute.String(wfotel.AttrCallOutcome, "error")); n != 1 {
		t.Errorf("error samples %d", n)
	}
	if n := r.sum(wfotel.MetricCallRecords, attribute.String(wfotel.AttrCallStatus, "retry"), attribute.String(wfotel.AttrFlow, "otel-retry")); n != 1 {
		t.Errorf("retry records %d", n)
	}
	if n := r.count(wfotel.MetricCallDuration, attribute.String(wfotel.AttrCallStatus, "retry")); n != 0 {
		t.Errorf("a retry record was timed as a finished call: %d", n)
	}
	if n := r.count(wfotel.MetricCallDuration, attribute.String(wfotel.AttrCallStatus, "done"), attribute.String(wfotel.AttrCallKind, "do")); n != 1 {
		t.Errorf("done call durations %d", n)
	}
}

func TestSnoozeIsNotAnError(t *testing.T) {
	for name, snooze := range map[string]error{
		"plain":   workflow.Snooze(0),
		"wrapped": fmt.Errorf("later: %w", workflow.Snooze(0)),
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			if _, err := inline(r, context.Background(), doFlow("otel-snooze-"+name, tries(snooze)), item{1}); err != nil {
				t.Fatal(err)
			}
			do := r.named("workflow.do charge")
			if len(do) != 2 {
				t.Fatalf("%d do spans", len(do))
			}
			s := do[0]
			if str(t, s, wfotel.AttrCallOutcome) != "snooze" || s.Status().Code != codes.Unset || len(s.Events()) != 0 {
				t.Errorf("snoozed try %v %v %v", s.Attributes(), s.Status(), s.Events())
			}
			if n := r.sum(wfotel.MetricCallRecords, attribute.String(wfotel.AttrCallStatus, "snooze")); n != 1 {
				t.Errorf("snooze records %d", n)
			}
		})
	}
}

func TestPermanentFailure(t *testing.T) {
	r := newRig(t)
	_, err := inline(r, context.Background(), doFlow("otel-perm", tries(workflow.Permanent(errors.New("declined")))), item{1})
	if err == nil {
		t.Fatal("the run did not fail")
	}
	do := r.named("workflow.do charge")
	if len(do) != 1 || str(t, do[0], wfotel.AttrCallOutcome) != "permanent" || do[0].Status().Code != codes.Error {
		t.Fatalf("spans %v", r.ended())
	}
	if n := r.sum(wfotel.MetricRunEnds, attribute.String(wfotel.AttrFlow, "otel-perm"), attribute.String(wfotel.AttrRunStatus, "failed")); n != 1 {
		t.Errorf("failed runs %d", n)
	}
	if n := r.count(wfotel.MetricCallDuration, attribute.String(wfotel.AttrCallStatus, "failed"), attribute.String(wfotel.AttrCallKind, "do")); n != 1 {
		t.Errorf("failed call durations %d", n)
	}
}

// Under RunInline a run's spans join the caller's trace.
func TestCallerSpanIsTheParent(t *testing.T) {
	r := newRig(t)
	ctx, caller := r.tp.Tracer("caller").Start(context.Background(), "caller")
	if _, err := inline(r, ctx, doFlow("otel-parent", tries()), item{1}); err != nil {
		t.Fatal(err)
	}
	caller.End()
	body := r.named("workflow.body")
	if len(body) != 1 || body[0].Parent().SpanID() != caller.SpanContext().SpanID() {
		t.Fatalf("the body's span is not the caller's child: %v", r.ended())
	}
}

func TestSpanName(t *testing.T) {
	r := newRig(t, wfotel.WithSpanName(func(c workflow.CallInfo) string { return "custom." + string(c.Kind) }))
	if _, err := inline(r, context.Background(), doFlow("otel-name", tries()), item{1}); err != nil {
		t.Fatal(err)
	}
	if len(r.named("custom.do")) != 1 || len(r.named("custom.body")) != 1 {
		t.Fatalf("spans %v", r.ended())
	}
}

func TestDefaultSpanNames(t *testing.T) {
	for _, c := range []struct {
		info workflow.CallInfo
		want string
	}{
		{workflow.CallInfo{Kind: "do", Action: "charge", Key: "pay#3"}, "workflow.do charge"},
		{workflow.CallInfo{Kind: "run", Key: "price-for-order-81#12"}, "workflow.run"},
		{workflow.CallInfo{Kind: "body", Key: "~body"}, "workflow.body"},
	} {
		if got := wfotel.SpanName(c.info); got != c.want {
			t.Errorf("SpanName(%+v) = %q, want %q", c.info, got, c.want)
		}
	}
}

// A body that parks unwinds through the interceptor: its span ends then,
// with no error.
func TestParkedBodyIsNotAnError(t *testing.T) {
	r := newRig(t)
	fl := workflow.Define("otel-park", func(ctx workflow.Ctx, in item) (item, error) {
		if err := workflow.Sleep(ctx, "nap", 20*time.Millisecond); err != nil {
			return item{}, err
		}
		return workflow.Run(ctx, "price", func(context.Context) (item, error) { return item{N: 7}, nil })
	})
	out, err := onEngine(r, fl, item{1})
	if err != nil || out.N != 7 {
		t.Fatalf("%v %v", out, err)
	}
	body := r.named("workflow.body")
	if len(body) != 1 {
		t.Fatalf("%d body spans: %v", len(body), r.ended())
	}
	if str(t, body[0], wfotel.AttrCallOutcome) != "unwound" || body[0].Status().Code != codes.Unset || len(body[0].Events()) != 0 {
		t.Errorf("parked body %v %v", body[0].Attributes(), body[0].Status())
	}
	if run := r.named("workflow.run"); len(run) != 1 || str(t, run[0], wfotel.AttrCallOutcome) != "ok" {
		t.Errorf("run spans %v", r.ended())
	}
}

func TestJobBodyPanic(t *testing.T) {
	r := newRig(t)
	fl := workflow.Define("otel-panic", func(ctx workflow.Ctx, in item) (item, error) { panic("kaboom") })
	if _, err := onEngine(r, fl, item{1}); err == nil || !strings.Contains(err.Error(), "kaboom") {
		t.Fatalf("the run did not fail with the panic: %v", err)
	}
	body := r.named("workflow.body")
	if len(body) != 1 || str(t, body[0], wfotel.AttrCallOutcome) != "panic" || body[0].Status().Code != codes.Error {
		t.Fatalf("spans %v", r.ended())
	}
	if !strings.Contains(body[0].Status().Description, "kaboom") {
		t.Errorf("status %v", body[0].Status())
	}
	if n := r.sum(wfotel.MetricRunEnds, attribute.String(wfotel.AttrRunStatus, "failed")); n != 1 {
		t.Errorf("failed runs %d", n)
	}
}
